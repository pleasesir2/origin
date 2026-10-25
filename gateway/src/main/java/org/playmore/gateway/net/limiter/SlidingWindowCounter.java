package org.playmore.gateway.net.limiter;

/**
 * 毫秒精度分桶滑动窗口计数器（单连接私有，非线程安全）。
 * <p>
 * <b>解决的问题</b>：原实现按整秒取窗口（{@code currentTimeMillis()/1000}），窗口在秒边界
 * 整体清零，攻击者可在第 999ms 打满配额、第 1001ms 再打满一次，2ms 内穿透 2 倍配额。
 * 本类把窗口切成 N 个等宽桶并逐桶老化，使<b>任意</b>连续 {@code windowMs} 区间的总量都受限。
 * <p>
 * <b>算法</b>：
 * <ol>
 *   <li>桶索引 = {@code (now / bucketSpanMs) % buckets}，环形复用</li>
 *   <li>命中新桶时先把该桶「老化」（清零）再计数，等价于滑出窗口的量被丢弃</li>
 *   <li>若距上次访问超过整个窗口，全量清零（长时间空闲的连接不残留历史计数）</li>
 *   <li>窗口内总量 = 各桶之和，与阈值比较</li>
 * </ol>
 * <p>
 * <b>精度与开销</b>：残留误差最大为一个桶跨度（默认 100ms，即 1.1 倍而非 2 倍穿透）；
 * 每连接仅额外占用 {@code buckets} 个 int + 两个 long，无对象分配、无锁，适合每消息调用。
 * <p>
 * <b>线程安全</b>：<b>非线程安全</b>，依赖「单连接的消息在同一 EventLoop 线程串行处理」这一
 * Vert.x/Netty 语义。切勿跨连接共享实例。
 *
 * @author playmore
 */
public final class SlidingWindowCounter {

    private final int bucketCount;
    private final long bucketSpanMs;
    private final long windowMs;

    /** 环形桶计数。 */
    private final int[] buckets;
    /** 每个桶当前所属的「桶纪元」（now / bucketSpanMs），用于判断桶是否已过期需老化。 */
    private final long[] bucketEpoch;

    /** 窗口内总量缓存，避免每次求和遍历（桶数少时收益有限，但省掉热路径循环）。 */
    private int total;
    /** 上次访问时间，用于长时间空闲的整体清零。 */
    private long lastTouchMs = Long.MIN_VALUE;

    public SlidingWindowCounter(int bucketCount, long bucketSpanMs) {
        if (bucketCount <= 0) {
            throw new IllegalArgumentException("bucketCount 必须为正: " + bucketCount);
        }
        if (bucketSpanMs <= 0) {
            throw new IllegalArgumentException("bucketSpanMs 必须为正: " + bucketSpanMs);
        }
        this.bucketCount = bucketCount;
        this.bucketSpanMs = bucketSpanMs;
        this.windowMs = bucketSpanMs * bucketCount;
        this.buckets = new int[bucketCount];
        this.bucketEpoch = new long[bucketCount];
        // 初始纪元置为不可能命中的值，保证首次访问必然触发老化写入
        java.util.Arrays.fill(this.bucketEpoch, Long.MIN_VALUE);
    }

    /**
     * 记录一次消息并返回当前滑动窗口内的累计量。
     *
     * @param nowMs 当前时间（毫秒，调用方传入以便测试注入）
     * @return 记录本次之后，窗口内的消息总量
     */
    public int recordAndGet(long nowMs) {
        long epoch = Math.floorDiv(nowMs, bucketSpanMs);

        // 长时间空闲：整窗失效，直接全量清零（比逐桶老化更快且语义等价）
        if (lastTouchMs != Long.MIN_VALUE && nowMs - lastTouchMs >= windowMs) {
            reset();
        }
        lastTouchMs = nowMs;

        int idx = (int) Math.floorMod(epoch, (long) bucketCount);
        if (bucketEpoch[idx] != epoch) {
            // 该桶已滑出窗口：先扣掉旧值再复用
            total -= buckets[idx];
            buckets[idx] = 0;
            bucketEpoch[idx] = epoch;
        }
        buckets[idx]++;
        total++;
        return total;
    }

    /**
     * 只读查询当前窗口总量（不计数）。会顺带老化已过期的桶，保证读数不虚高。
     *
     * @param nowMs 当前时间（毫秒）
     */
    public int currentTotal(long nowMs) {
        long epoch = Math.floorDiv(nowMs, bucketSpanMs);
        long oldestValidEpoch = epoch - bucketCount + 1;
        int sum = 0;
        for (int i = 0; i < bucketCount; i++) {
            if (bucketEpoch[i] >= oldestValidEpoch && bucketEpoch[i] <= epoch) {
                sum += buckets[i];
            }
        }
        return sum;
    }

    /** 清空全部计数。 */
    public void reset() {
        java.util.Arrays.fill(buckets, 0);
        java.util.Arrays.fill(bucketEpoch, Long.MIN_VALUE);
        total = 0;
    }

    public int bucketCount() {
        return bucketCount;
    }

    public long bucketSpanMs() {
        return bucketSpanMs;
    }

    /** 实际窗口长度（{@code bucketSpanMs * bucketCount}，可能略大于配置的 window-ms）。 */
    public long windowMs() {
        return windowMs;
    }
}
