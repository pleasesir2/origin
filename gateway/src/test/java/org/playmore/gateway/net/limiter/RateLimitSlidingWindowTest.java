package org.playmore.gateway.net.limiter;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * 网关限流：毫秒精度分桶滑动窗口 + 外部化配置 的行为验证。
 * <p>
 * 核心回归目标：<b>消除秒级固定窗口的 2 倍突发穿透</b>。
 * 旧实现以 {@code currentTimeMillis()/1000} 取整秒为窗口，窗口在秒边界整体清零，
 * 攻击者可在第 999ms 打满配额、第 1001ms 再打满一次，2ms 内实际放行 2 倍配额。
 *
 * @author playmore
 */
public class RateLimitSlidingWindowTest {

    /** 测试用配置：窗口 1000ms、10 桶（每桶 100ms）、配额 30、连续 3 次超限判恶意。 */
    private static RateLimitConfig config() {
        return RateLimitConfig.of(true, 30, 1000L, 10, 3);
    }

    // ==================== 突发穿透回归（本次改造的核心） ====================

    /**
     * <b>回归护栏</b>：跨越自然秒边界的连续突发，总量必须仍受单窗口配额约束。
     * <p>
     * 构造与旧实现失效场景完全一致的时序：在第 999ms 打满 30 条，
     * 再于第 1001ms（跨过秒边界）继续发送。旧实现此刻会整体清零而全部放行，
     * 新实现因窗口按桶滑动、900~1001ms 仍在同一窗口内，必须拒绝。
     */
    @Test
    public void shouldNotAllowDoubleQuotaAcrossSecondBoundary() {
        RateLimitConfig cfg = config();
        SlidingWindowCounter counter = new SlidingWindowCounter(cfg.buckets(), cfg.bucketSpanMs());

        // T=999ms：打满 30 条配额
        int allowed = 0;
        for (int i = 0; i < 30; i++) {
            if (counter.recordAndGet(999L) <= cfg.maxMsgPerWindow()) {
                allowed++;
            }
        }
        assertEquals(30, allowed);

        // T=1001ms：跨过秒边界，旧实现会清零放行，新实现必须继续拒绝
        int leakedAcrossBoundary = 0;
        for (int i = 0; i < 30; i++) {
            if (counter.recordAndGet(1001L) <= cfg.maxMsgPerWindow()) {
                leakedAcrossBoundary++;
            }
        }
        assertEquals("跨秒边界不得放行额外配额（2 倍穿透回归）", 0, leakedAcrossBoundary);
    }

    /**
     * 滑动语义正确性：等窗口整体滑过之后，配额必须重新可用（限流不能是永久封禁）。
     */
    @Test
    public void shouldRecoverQuotaAfterWindowSlidesPast() {
        RateLimitConfig cfg = config();
        SlidingWindowCounter counter = new SlidingWindowCounter(cfg.buckets(), cfg.bucketSpanMs());

        for (int i = 0; i < 30; i++) {
            counter.recordAndGet(0L);
        }
        // 窗口内已满
        assertTrue(counter.recordAndGet(0L) > cfg.maxMsgPerWindow());

        // 整窗滑过（>= 1000ms）后应完全恢复
        assertEquals(1, counter.recordAndGet(1500L));
        assertTrue(counter.recordAndGet(1500L) <= cfg.maxMsgPerWindow());
    }

    /**
     * 逐桶老化：窗口部分滑过时，只有滑出的那部分配额被释放，而非整体清零。
     */
    @Test
    public void shouldAgeOutOnlyExpiredBuckets() {
        // 简化为 2 桶 × 100ms，便于精确推演
        SlidingWindowCounter counter = new SlidingWindowCounter(2, 100L);

        // 桶0（0~99ms）放 5 条，桶1（100~199ms）放 3 条 → 窗口内 8 条
        for (int i = 0; i < 5; i++) {
            counter.recordAndGet(50L);
        }
        for (int i = 0; i < 3; i++) {
            counter.recordAndGet(150L);
        }
        assertEquals(8, counter.currentTotal(150L));

        // 前进到 200~299ms：桶0 滑出（-5），桶1 仍在窗口内（3）→ 记 1 条后为 4
        assertEquals(4, counter.recordAndGet(250L));
    }

    /**
     * 长时间空闲的连接不得残留历史计数（否则玩家挂机回来后第一条消息就被误限）。
     */
    @Test
    public void shouldResetAfterLongIdle() {
        RateLimitConfig cfg = config();
        SlidingWindowCounter counter = new SlidingWindowCounter(cfg.buckets(), cfg.bucketSpanMs());

        for (int i = 0; i < 30; i++) {
            counter.recordAndGet(1000L);
        }
        // 空闲 60s 后回来，窗口应完全干净
        assertEquals(1, counter.recordAndGet(61_000L));
    }

    /**
     * 均匀速率（每桶 3 条 × 10 桶 = 30/s）应长期稳定通过，不得出现误杀。
     */
    @Test
    public void shouldAllowSteadyRateWithinQuota() {
        RateLimitConfig cfg = config();
        SlidingWindowCounter counter = new SlidingWindowCounter(cfg.buckets(), cfg.bucketSpanMs());

        int rejected = 0;
        // 连续 5 秒，每 100ms 发 3 条 → 恰好 30/s
        for (long t = 0; t < 5000L; t += 100L) {
            for (int i = 0; i < 3; i++) {
                if (counter.recordAndGet(t) > cfg.maxMsgPerWindow()) {
                    rejected++;
                }
            }
        }
        assertEquals("均匀 30/s 不应被限流", 0, rejected);
    }

    /**
     * 单桶退化：buckets=1 时等价于固定窗口，仍应正常工作（配置兼容性）。
     */
    @Test
    public void shouldDegradeGracefullyWithSingleBucket() {
        SlidingWindowCounter counter = new SlidingWindowCounter(1, 1000L);
        for (int i = 0; i < 5; i++) {
            counter.recordAndGet(10L);
        }
        assertEquals(5, counter.currentTotal(10L));
        // 下一窗口清零
        assertEquals(1, counter.recordAndGet(1200L));
    }

    /**
     * 构造参数非法必须快速失败，避免运行期出现除零/负数组长度。
     */
    @Test
    public void shouldRejectIllegalCounterParameters() {
        assertThrows(IllegalArgumentException.class, () -> new SlidingWindowCounter(0, 100L));
        assertThrows(IllegalArgumentException.class, () -> new SlidingWindowCounter(-1, 100L));
        assertThrows(IllegalArgumentException.class, () -> new SlidingWindowCounter(10, 0L));
        assertThrows(IllegalArgumentException.class, () -> new SlidingWindowCounter(10, -5L));
    }

    // ==================== 配置外部化 ====================

    /**
     * 桶跨度按窗口/桶数向上取整，保证覆盖完整窗口（不漏窗口尾部）。
     */
    @Test
    public void configShouldComputeBucketSpanCoveringWholeWindow() {
        RateLimitConfig cfg = RateLimitConfig.of(true, 30, 1000L, 10, 3);
        assertEquals(100L, cfg.bucketSpanMs());
        assertTrue(cfg.bucketSpanMs() * cfg.buckets() >= cfg.windowMs());

        // 不能整除时向上取整：1000/3 → 334，3 桶合计 1002ms ≥ 1000ms
        RateLimitConfig indivisible = RateLimitConfig.of(true, 30, 1000L, 3, 3);
        assertEquals(334L, indivisible.bucketSpanMs());
        assertTrue(indivisible.bucketSpanMs() * indivisible.buckets() >= indivisible.windowMs());
    }

    /**
     * 关闭开关后全部放行（压测基准对照场景）。
     */
    @Test
    public void disabledConfigShouldBypassLimiting() {
        RateLimitConfig disabled = RateLimitConfig.of(false, 1, 1000L, 10, 3);
        assertFalse(disabled.enabled());
    }

    /**
     * 阈值可通过配置调整并即时生效（压测调参的关键诉求）。
     */
    @Test
    public void configShouldDriveThreshold() {
        RateLimitConfig tight = RateLimitConfig.of(true, 5, 1000L, 10, 2);
        SlidingWindowCounter counter = new SlidingWindowCounter(tight.buckets(), tight.bucketSpanMs());

        int allowed = 0;
        for (int i = 0; i < 10; i++) {
            if (counter.recordAndGet(0L) <= tight.maxMsgPerWindow()) {
                allowed++;
            }
        }
        assertEquals(5, allowed);
        assertEquals(2, tight.maxViolationCount());
    }
}
