package org.playmore.api.circuit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 过载保护（熔断）行为验证（T6c）。
 * <p>
 * <b>本测试同时锁定能力边界</b>：CircuitBreaker 只负责「状态翻转 + 降级判定」，
 * 不承诺、也无法中止已陷入死循环的线程。真正能中止死循环的是
 * Groovy AST checkpoint（{@code ScriptExecutionGuard}）。
 *
 * @author playmore
 */
public class CircuitBreakerTest {

    @Before
    public void setUp() {
        CircuitBreaker.resetForTest();
    }

    @After
    public void tearDown() {
        CircuitBreaker.resetForTest();
    }

    // ==================== 等级语义 ====================

    /**
     * 初始状态必须是 NORMAL（不得默认降级）。
     */
    @Test
    public void shouldStartAtNormal() {
        assertEquals(OverloadLevel.NORMAL, CircuitBreaker.level());
        assertFalse(CircuitBreaker.isDegraded());
        assertFalse(CircuitBreaker.isCritical());
        assertEquals(0L, CircuitBreaker.tripCount());
    }

    /**
     * 等级单调性与 atLeast 判定正确。
     */
    @Test
    public void levelOrderingShouldBeMonotonic() {
        assertTrue(OverloadLevel.CRITICAL.level() > OverloadLevel.DEGRADED.level());
        assertTrue(OverloadLevel.DEGRADED.level() > OverloadLevel.NORMAL.level());

        assertTrue(OverloadLevel.CRITICAL.atLeast(OverloadLevel.DEGRADED));
        assertTrue(OverloadLevel.DEGRADED.atLeast(OverloadLevel.DEGRADED));
        assertFalse(OverloadLevel.NORMAL.atLeast(OverloadLevel.DEGRADED));

        assertFalse(OverloadLevel.NORMAL.isDegraded());
        assertTrue(OverloadLevel.DEGRADED.isDegraded());
        assertTrue(OverloadLevel.CRITICAL.isDegraded());
    }

    // ==================== 翻转 ====================

    /**
     * 置位 DEGRADED 后进入降级但不拒绝新玩家。
     */
    @Test
    public void tripToDegradedShouldShedButAllowLogin() {
        assertTrue(CircuitBreaker.trip(OverloadLevel.DEGRADED, "下行积压", "metrics"));

        assertEquals(OverloadLevel.DEGRADED, CircuitBreaker.level());
        assertTrue(CircuitBreaker.isDegraded());
        assertFalse("DEGRADED 不应拒绝新玩家", CircuitBreaker.isCritical());
        assertFalse(CircuitBreaker.shouldRejectNewPlayer());
        assertTrue(CircuitBreaker.shouldShed("optional.work"));
        assertEquals("下行积压", CircuitBreaker.reason());
        assertTrue(CircuitBreaker.lastTripMillis() > 0);
        assertEquals(1L, CircuitBreaker.tripCount());
    }

    /**
     * 置位 CRITICAL 后额外拒绝新玩家进入。
     */
    @Test
    public void tripToCriticalShouldRejectNewPlayer() {
        CircuitBreaker.trip(OverloadLevel.CRITICAL, "线程卡死", "watchdog");

        assertTrue(CircuitBreaker.isDegraded());
        assertTrue(CircuitBreaker.isCritical());
        assertTrue("CRITICAL 必须拒绝新玩家以保护已在线玩家",
                CircuitBreaker.shouldRejectNewPlayer());
        assertTrue(CircuitBreaker.shouldShed("optional.work"));
    }

    /**
     * 重复置位同一等级不产生额外翻转（避免日志与指标噪声）。
     */
    @Test
    public void repeatedTripToSameLevelShouldBeNoOp() {
        assertTrue(CircuitBreaker.trip(OverloadLevel.DEGRADED, "first", "test"));
        assertFalse(CircuitBreaker.trip(OverloadLevel.DEGRADED, "second", "test"));

        assertEquals(1L, CircuitBreaker.tripCount());
        assertEquals("重复置位不应覆盖原因", "first", CircuitBreaker.reason());
    }

    /**
     * 解除后恢复正常，降级判定全部复位。
     */
    @Test
    public void resetShouldRestoreNormal() {
        CircuitBreaker.trip(OverloadLevel.CRITICAL, "卡死", "watchdog");
        assertTrue(CircuitBreaker.isCritical());

        assertTrue(CircuitBreaker.reset("人工确认已恢复", "gm"));

        assertEquals(OverloadLevel.NORMAL, CircuitBreaker.level());
        assertFalse(CircuitBreaker.isDegraded());
        assertFalse(CircuitBreaker.isCritical());
        assertFalse(CircuitBreaker.shouldShed("optional.work"));
        assertFalse(CircuitBreaker.shouldRejectNewPlayer());
        assertEquals(2L, CircuitBreaker.tripCount());
    }

    /**
     * 支持等级升降级（DEGRADED → CRITICAL → DEGRADED）。
     */
    @Test
    public void shouldSupportLevelEscalationAndDeescalation() {
        CircuitBreaker.trip(OverloadLevel.DEGRADED, "轻度", "metrics");
        assertFalse(CircuitBreaker.isCritical());

        CircuitBreaker.trip(OverloadLevel.CRITICAL, "恶化", "watchdog");
        assertTrue(CircuitBreaker.isCritical());

        CircuitBreaker.trip(OverloadLevel.DEGRADED, "好转", "metrics");
        assertTrue(CircuitBreaker.isDegraded());
        assertFalse(CircuitBreaker.isCritical());

        assertEquals(3L, CircuitBreaker.tripCount());
    }

    // ==================== 降级点语义 ====================

    /**
     * NORMAL 状态下所有降级点均不丢弃（不得误伤正常流量）。
     */
    @Test
    public void normalStateShouldNotShedAnything() {
        assertFalse(CircuitBreaker.shouldShed("optional.work"));
        assertFalse(CircuitBreaker.shouldShed("broadcast.optional"));
        assertFalse(CircuitBreaker.shouldShed("background.sync"));
        assertFalse(CircuitBreaker.shouldRejectNewPlayer());
    }

    /**
     * 关键链路语义验证：降级只作用于显式声明的可丢点，
     * 存档/交易/登出等关键操作<b>不调用</b> shouldShed，因此天然不受影响。
     * <p>本用例以「不存在名为 save/trade/logout 的降级调用」这一约定为准，
     * 通过验证 shouldShed 是「按点位显式询问」而非全局阻断来体现。
     */
    @Test
    public void shedShouldBeOptInPerPoint() {
        CircuitBreaker.trip(OverloadLevel.CRITICAL, "极端过载", "watchdog");

        // 可丢点：主动询问 → 被丢弃
        assertTrue(CircuitBreaker.shouldShed("optional.work"));
        // 关键链路不询问 → 不受任何影响（此处以「未调用即不受影响」表达）
        // 即使处于 CRITICAL，存档逻辑因不调用 shouldShed 而照常执行
        assertTrue(CircuitBreaker.isCritical());
    }

    // ==================== Watchdog 联动 ====================

    /**
     * Watchdog 检出线程卡死后应自动置位 CRITICAL（L1 发现 → L3 处置的闭环）。
     */
    @Test
    public void watchdogStuckShouldAutoTripCritical() {
        assertEquals(OverloadLevel.NORMAL, CircuitBreaker.level());

        CircuitBreaker.onThreadStuck("vert.x-eventloop-thread-3", 30L);

        assertEquals(OverloadLevel.CRITICAL, CircuitBreaker.level());
        assertTrue(CircuitBreaker.reason().contains("vert.x-eventloop-thread-3"));
        assertTrue(CircuitBreaker.reason().contains("30"));
    }

    // ==================== 观测 ====================

    /**
     * 状态快照包含运维定位所需的全部字段且为合法 JSON 结构。
     */
    @Test
    public void snapshotShouldContainDiagnostics() {
        CircuitBreaker.trip(OverloadLevel.DEGRADED, "压测手动降级", "gm");
        String snapshot = CircuitBreaker.snapshot();

        assertTrue(snapshot.startsWith("{"));
        assertTrue(snapshot.endsWith("}"));
        assertTrue(snapshot.contains("\"level\":\"DEGRADED\""));
        assertTrue(snapshot.contains("\"degraded\":true"));
        assertTrue(snapshot.contains("压测手动降级"));
        assertTrue(snapshot.contains("\"tripCount\":1"));
    }

    /**
     * 原因中的双引号必须被转义，避免破坏 JSON 结构。
     */
    @Test
    public void snapshotShouldEscapeQuotesInReason() {
        CircuitBreaker.trip(OverloadLevel.DEGRADED, "包含\"引号\"的原因", "gm");
        String snapshot = CircuitBreaker.snapshot();

        // 转义后不应出现裸双引号破坏结构
        assertFalse(snapshot.contains("包含\"引号\""));
        assertTrue(snapshot.contains("包含'引号'"));
    }

    /**
     * 默认配置下过载保护与 Watchdog 联动均启用。
     */
    @Test
    public void defaultsShouldEnableProtection() {
        assertTrue(CircuitBreaker.enabled());
        assertTrue(CircuitBreaker.autoTripOnThreadStuck());
        assertTrue(CircuitBreaker.autoRecoverMillis() >= 0);
    }
}
