package org.playmore.gateway.net.limiter;

import org.playmore.common.config.AppConfig;

/**
 * 网关消息限流配置（外部化 + 启动期校验）。
 * <p>
 * <b>为什么外部化</b>：阈值原先硬编码在 {@code GateNetComponent}/{@code MessageRateLimiter} 中，
 * 压测时无法在不改代码的前提下调参，不同消息频率也无法差异化配置。
 * <p>
 * <b>配置</b>（application.conf）：
 * <pre>
 * gateway {
 *   rate-limit {
 *     enabled = true             # 总开关；false 时全部放行（仅用于本地调试/基准对照）
 *     max-msg-per-window = 30    # 单连接在滑动窗口内允许的最大消息数
 *     window-ms = 1000           # 滑动窗口总长度（毫秒）
 *     buckets = 10               # 窗口分桶数；桶越多越平滑，代价是每连接多占几个 int
 *     max-violation-count = 3    # 连续超限次数达到此值判定为恶意连接（上层关闭）
 *   }
 * }
 * </pre>
 * <p>
 * <b>为什么要分桶</b>：原实现以 {@code System.currentTimeMillis() / 1000} 取整秒作为窗口，
 * 窗口在秒边界瞬间整体重置，攻击者可在第 999ms 发满 30 条、第 1001ms 再发满 30 条，
 * 2ms 内实际穿透 60 条（<b>2 倍突发穿透</b>）。改为「窗口切 N 桶 + 逐桶老化」后，
 * 任意连续 {@code window-ms} 区间内的总量都受 {@code max-msg-per-window} 约束。
 * <p>
 * <b>线程安全</b>：本类只读不可变；启动期一次性加载，运行期无锁访问。
 *
 * @author playmore
 */
public final class RateLimitConfig {

    /** 默认：单连接每秒 30 条。 */
    public static final int DEFAULT_MAX_MSG_PER_WINDOW = 30;
    /** 默认窗口 1 秒。 */
    public static final long DEFAULT_WINDOW_MS = 1000L;
    /** 默认 10 桶（每桶 100ms），突发穿透被压到 1.1 倍以内。 */
    public static final int DEFAULT_BUCKETS = 10;
    /** 默认连续 3 次超限判恶意。 */
    public static final int DEFAULT_MAX_VIOLATION_COUNT = 3;

    private static volatile RateLimitConfig instance;

    private final boolean enabled;
    private final int maxMsgPerWindow;
    private final long windowMs;
    private final int buckets;
    private final int maxViolationCount;
    private final long bucketSpanMs;

    private RateLimitConfig(boolean enabled, int maxMsgPerWindow, long windowMs,
                            int buckets, int maxViolationCount) {
        this.enabled = enabled;
        this.maxMsgPerWindow = maxMsgPerWindow;
        this.windowMs = windowMs;
        this.buckets = buckets;
        this.maxViolationCount = maxViolationCount;
        // 向上取整，保证 buckets * bucketSpanMs >= windowMs，不会漏掉窗口尾部
        this.bucketSpanMs = Math.max(1L, (windowMs + buckets - 1) / buckets);
    }

    /**
     * 从配置加载（幂等，首次调用时解析并校验）。
     * <p>
     * 非法配置一律回退到默认值并保持可用（fail-open），避免因限流配置写错导致网关无法启动；
     * 但 {@code enabled} 保持用户显式意图。
     */
    public static RateLimitConfig get() {
        RateLimitConfig local = instance;
        if (local == null) {
            synchronized (RateLimitConfig.class) {
                local = instance;
                if (local == null) {
                    local = load();
                    instance = local;
                }
            }
        }
        return local;
    }

    private static RateLimitConfig load() {
        try {
            return loadFromConfig();
        } catch (Throwable t) {
            // fail-open：AppConfig 未初始化（单元测试）或配置解析异常时，
            // 回退到默认值而非抛出——限流是保护手段，不应成为启动/测试的单点故障。
            return new RateLimitConfig(true, DEFAULT_MAX_MSG_PER_WINDOW, DEFAULT_WINDOW_MS,
                    DEFAULT_BUCKETS, DEFAULT_MAX_VIOLATION_COUNT);
        }
    }

    private static RateLimitConfig loadFromConfig() {
        boolean enabled = AppConfig.getBoolean("gateway.rate-limit.enabled", true);
        int maxMsg = AppConfig.getInt("gateway.rate-limit.max-msg-per-window", DEFAULT_MAX_MSG_PER_WINDOW);
        long windowMs = AppConfig.getLong("gateway.rate-limit.window-ms", DEFAULT_WINDOW_MS);
        int buckets = AppConfig.getInt("gateway.rate-limit.buckets", DEFAULT_BUCKETS);
        int maxViolation = AppConfig.getInt("gateway.rate-limit.max-violation-count", DEFAULT_MAX_VIOLATION_COUNT);

        if (maxMsg <= 0) {
            maxMsg = DEFAULT_MAX_MSG_PER_WINDOW;
        }
        if (windowMs <= 0) {
            windowMs = DEFAULT_WINDOW_MS;
        }
        // 桶数下限 1（等价退化为固定窗口），上限 100（再多只增内存不增精度收益）
        if (buckets <= 0 || buckets > 100) {
            buckets = DEFAULT_BUCKETS;
        }
        if (maxViolation <= 0) {
            maxViolation = DEFAULT_MAX_VIOLATION_COUNT;
        }
        return new RateLimitConfig(enabled, maxMsg, windowMs, buckets, maxViolation);
    }

    /**
     * 供测试构造独立实例，避免测试之间通过单例互相污染。
     */
    public static RateLimitConfig of(boolean enabled, int maxMsgPerWindow, long windowMs,
                                     int buckets, int maxViolationCount) {
        return new RateLimitConfig(enabled, maxMsgPerWindow, windowMs, buckets, maxViolationCount);
    }

    /** 仅供测试重置单例。 */
    static void resetForTest() {
        instance = null;
    }

    public boolean enabled() {
        return enabled;
    }

    public int maxMsgPerWindow() {
        return maxMsgPerWindow;
    }

    public long windowMs() {
        return windowMs;
    }

    public int buckets() {
        return buckets;
    }

    public int maxViolationCount() {
        return maxViolationCount;
    }

    /** 单个桶覆盖的毫秒跨度。 */
    public long bucketSpanMs() {
        return bucketSpanMs;
    }

    @Override
    public String toString() {
        return "RateLimitConfig{enabled=" + enabled
                + ", maxMsgPerWindow=" + maxMsgPerWindow
                + ", windowMs=" + windowMs
                + ", buckets=" + buckets
                + ", bucketSpanMs=" + bucketSpanMs
                + ", maxViolationCount=" + maxViolationCount + '}';
    }
}
