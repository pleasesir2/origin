package org.playmore.common.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.playmore.common.metrics.impl.MongoDbMetric;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.ToDoubleFunction;

/**
 * 指标门面（对标 Dropwizard Metrics 的静态 API）—— 全项目唯一的指标记录入口
 * <p>
 * 设计目标：为非 Spring/Guice 注入的场景（例如静态方法、Verticle 引导期代码）
 * 提供一个统一、易用的指标入口，底层使用 Micrometer 的 {@link Metrics#globalRegistry}。
 * <p>
 * <b>Registry 装配</b>：本类只负责记录，不负责装配。Prometheus 等具体 Registry 的创建与
 * Vert.x 集成由 {@code org.playmore.api.metrics.VertxMetricsBootstrap} 完成，
 * 装配时通过 {@link #addRegistry(MeterRegistry)} 挂入全局组合注册中心，
 * 此后所有经本门面记录的指标自动导出。
 * <p>
 * 使用方式：
 * <pre>
 *   // 计数器（枚举方式，推荐；指标名一律由实现 Metric 的域枚举提供，禁止裸字符串）
 *   MetricsManager.increment(ActorMetric.MESSAGE_SLOW, "address", address);
 *
 *   // 高频缓存 Timer（避免重复 builder → register 开销）
 *   MetricsManager.cachedTimer(MongoDbMetric.OPERATION_DURATION, "operation", op)
 *           .record(cost, TimeUnit.MILLISECONDS);
 *
 *   // 计时采样
 *   Timer.Sample sample = MetricsManager.startTimer();
 *   try {
 *       // ... 业务逻辑
 *   } finally {
 *       MetricsManager.stopTimer(sample, RpcMetric.CALL_DURATION, "method", "login");
 *   }
 * </pre>
 * <p>
 * 注意：tags 参数必须成对出现（key, value, key, value, ...），长度为奇数时会抛 {@link IllegalArgumentException}。
 *
 * @author zhangpeng
 */
public final class MetricsManager {

    /**
     * 默认注册进 globalRegistry 的 SimpleMeterRegistry，保证没有外部 registry 时依然能收集到内存指标。
     * 业务方可以通过 {@link #addRegistry(MeterRegistry)} 追加 Prometheus/OTel 等具体实现。
     */
    private static final SimpleMeterRegistry DEFAULT_REGISTRY = new SimpleMeterRegistry();

    static {
        Metrics.addRegistry(DEFAULT_REGISTRY);
    }

    // ==================== Timer / Counter 缓存（避免高频调用重复 builder → register → lookup） ====================

    private static final ConcurrentHashMap<String, Timer> TIMER_CACHE = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Counter> COUNTER_CACHE = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, DistributionSummary> SUMMARY_CACHE = new ConcurrentHashMap<>();

    private MetricsManager() {
    }

    /**
     * 获取底层的 composite registry（所有经本门面记录的指标都注册于此）。
     */
    public static CompositeMeterRegistry globalRegistry() {
        return Metrics.globalRegistry;
    }

    /**
     * 追加一个具体的 {@link MeterRegistry}（例如 PrometheusMeterRegistry）。
     */
    public static void addRegistry(MeterRegistry registry) {
        Metrics.addRegistry(Objects.requireNonNull(registry));
    }

    // ==================== Metric 枚举重载（推荐用法，禁止裸字符串） ====================

    public static Counter counter(Metric name, String... tags) {
        return counter(name.metricName(), tags);
    }

    public static Timer timer(Metric name, String... tags) {
        return timer(name.metricName(), tags);
    }

    public static Timer cachedTimer(Metric name, String... tags) {
        return cachedTimer(name.metricName(), tags);
    }

    public static Counter cachedCounter(Metric name, String... tags) {
        return cachedCounter(name.metricName(), tags);
    }

    public static <T> void gauge(Metric name, T obj, ToDoubleFunction<T> func, String... tags) {
        gauge(name.metricName(), obj, func, tags);
    }

    /**
     * 函数式计数器：计数由调用方自行累计（如热路径上的 {@code LongAdder}），采集时经 func 读取，
     * 热路径不经过 Micrometer。func 返回值必须单调不减（counter 语义）；obj 为弱引用持有。
     */
    public static <T> void functionCounter(Metric name, T obj, ToDoubleFunction<T> func, String... tags) {
        FunctionCounter.builder(name.metricName(), obj, func)
                .tags(tags)
                .register(Metrics.globalRegistry);
    }

    public static DistributionSummary summary(Metric name, String... tags) {
        return summary(name.metricName(), tags);
    }

    public static DistributionSummary cachedSummary(Metric name, String... tags) {
        return cachedSummary(name.metricName(), tags);
    }

    public static void increment(Metric name, String... tags) {
        increment(name.metricName(), tags);
    }

    public static void increment(Metric name, double amount, String... tags) {
        increment(name.metricName(), amount, tags);
    }

    // ==================== 计数器 ====================

    /**
     * 计数器 +1。
     *
     * @param name 指标名（建议使用点号分层命名：module.event.result）
     * @param tags 标签 key-value 对，必须成对出现
     */
    public static void increment(String name, String... tags) {
        cachedCounter(name, tags).increment();
    }

    /**
     * 计数器 +amount。
     */
    public static void increment(String name, double amount, String... tags) {
        Counter.builder(name)
                .tags(toTags(tags))
                .register(Metrics.globalRegistry)
                .increment(amount);
    }

    /**
     * 创建计数器。
     *
     * @param name 指标名称
     * @param tags 标签键值对（key1, value1, key2, value2, ...）
     * @return Counter
     */
    public static Counter counter(String name, String... tags) {
        return Counter.builder(name)
                .tags(tags)
                .register(Metrics.globalRegistry);
    }

    /**
     * 获取或创建缓存的 Counter（适用于高频调用场景）。
     * <p>
     * 缓存 key 由 name + tags 拼接而成，相同参数始终返回同一 Counter 实例。
     *
     * @param name 指标名称
     * @param tags 标签键值对
     * @return 缓存的 Counter 实例
     */
    public static Counter cachedCounter(String name, String... tags) {
        String cacheKey = buildCacheKey(name, tags);
        return COUNTER_CACHE.computeIfAbsent(cacheKey, k -> counter(name, tags));
    }

    // ==================== 计时器 ====================

    /**
     * 创建 Timer（记录耗时分布）。
     * <p>
     * 默认使用适合游戏服的直方图桶配置：
     * 1ms, 5ms, 10ms, 25ms, 50ms, 100ms, 250ms, 500ms, 1s, 5s
     *
     * @param name 指标名称
     * @param tags 标签键值对
     * @return Timer
     */
    public static Timer timer(String name, String... tags) {
        return Timer.builder(name)
                .tags(tags)
                .publishPercentileHistogram()
                .serviceLevelObjectives(
                        Duration.ofMillis(1),
                        Duration.ofMillis(5),
                        Duration.ofMillis(10),
                        Duration.ofMillis(25),
                        Duration.ofMillis(50),
                        Duration.ofMillis(100),
                        Duration.ofMillis(250),
                        Duration.ofMillis(500),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5)
                )
                .register(Metrics.globalRegistry);
    }

    /**
     * 获取或创建缓存的 Timer（适用于高频调用场景，避免重复 builder → register 开销）。
     * <p>
     * 缓存 key 由 name + tags 拼接而成，相同参数始终返回同一 Timer 实例。
     *
     * @param name 指标名称
     * @param tags 标签键值对
     * @return 缓存的 Timer 实例
     */
    public static Timer cachedTimer(String name, String... tags) {
        String cacheKey = buildCacheKey(name, tags);
        return TIMER_CACHE.computeIfAbsent(cacheKey, k -> timer(name, tags));
    }

    /**
     * 启动一个计时采样。
     */
    public static Timer.Sample startTimer() {
        return Timer.start(Metrics.globalRegistry);
    }

    /**
     * 停止计时采样并记录到指定指标。
     */
    public static void stopTimer(Timer.Sample sample, String name, String... tags) {
        if (sample == null) {
            return;
        }
        Timer timer = Timer.builder(name)
                .tags(toTags(tags))
                .register(Metrics.globalRegistry);
        sample.stop(timer);
    }

    /**
     * 直接记录一次耗时。
     */
    public static void record(String name, Duration duration, String... tags) {
        Timer.builder(name)
                .tags(toTags(tags))
                .register(Metrics.globalRegistry)
                .record(duration);
    }

    /**
     * 直接记录一次耗时（枚举名入口，chat 无状态化观测，doc/refactor/44 §17.3）。
     */
    public static void record(Metric name, Duration duration, String... tags) {
        record(name.metricName(), duration, tags);
    }

    /**
     * 记录一次任意数值分布（枚举名入口；DistributionSummary 语义，如批大小、条目数）。
     */
    public static void record(Metric name, double value, String... tags) {
        record(name.metricName(), value, tags);
    }

    /**
     * 记录 gauge 样式的观测值（使用 distribution summary 语义）。
     */
    public static void record(String name, double value, String... tags) {
        DistributionSummary.builder(name)
                .tags(toTags(tags))
                .register(Metrics.globalRegistry)
                .record(value);
    }

    // ==================== Gauge / Summary ====================

    /**
     * 创建 Gauge（监控某个数值的实时值）。
     *
     * @param name 指标名称
     * @param obj  被监控的对象
     * @param func 从对象中提取数值的函数
     * @param tags 标签键值对
     * @param <T>  对象类型
     */
    public static <T> void gauge(String name, T obj, ToDoubleFunction<T> func, String... tags) {
        Gauge.builder(name, obj, func)
                .tags(tags)
                .register(Metrics.globalRegistry);
    }

    /**
     * 创建 DistributionSummary（记录值的分布）。
     *
     * @param name 指标名称
     * @param tags 标签键值对
     * @return DistributionSummary
     */
    public static DistributionSummary summary(String name, String... tags) {
        return DistributionSummary.builder(name)
                .tags(tags)
                .register(Metrics.globalRegistry);
    }

    /**
     * 获取或创建缓存的 {@link DistributionSummary}（适用于高频调用场景，如每次入队记录队列深度）。
     * <p>
     * 直接调 {@link #summary(String, String...)} 每次都会走 builder → register → lookup，
     * 高频路径上不可接受。
     *
     * @param name 指标名称
     * @param tags 标签键值对
     * @return 缓存的 DistributionSummary 实例
     */
    public static DistributionSummary cachedSummary(String name, String... tags) {
        String cacheKey = buildCacheKey(name, tags);
        return SUMMARY_CACHE.computeIfAbsent(cacheKey, k -> summary(name, tags));
    }

    // ==================== 业务快捷方法 ====================

    /**
     * 记录 MongoDB 操作耗时。
     *
     * @param operation  操作类型（save, find, update, delete 等）
     * @param collection 集合名称
     * @param duration   耗时（毫秒）
     */
    public static void recordMongoDbDuration(String operation, String collection, long duration) {
        cachedTimer(MongoDbMetric.OPERATION_DURATION, "operation", operation, "collection", collection)
                .record(duration, TimeUnit.MILLISECONDS);
    }

    // ====================== 私有工具 ======================

    private static Iterable<Tag> toTags(String... tags) {
        if (tags == null || tags.length == 0) {
            return Tags.empty();
        }
        if ((tags.length & 1) != 0) {
            throw new IllegalArgumentException("tags 必须成对出现 (key,value)，实际长度=" + tags.length);
        }
        List<Tag> list = new ArrayList<>(tags.length / 2);
        for (int i = 0; i < tags.length; i += 2) {
            list.add(Tag.of(tags[i], tags[i + 1]));
        }
        return list;
    }

    /**
     * 构建缓存 key（name + tags 拼接）。
     */
    private static String buildCacheKey(String name, String... tags) {
        if (tags == null || tags.length == 0) {
            return name;
        }
        StringBuilder sb = new StringBuilder(name);
        for (String tag : tags) {
            sb.append(':').append(tag);
        }
        return sb.toString();
    }
}
