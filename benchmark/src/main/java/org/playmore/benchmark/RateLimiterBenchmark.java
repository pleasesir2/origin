package org.playmore.benchmark;

import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.playmore.gateway.net.limiter.RateLimitConfig;
import org.playmore.gateway.net.limiter.SlidingWindowCounter;

import java.util.concurrent.TimeUnit;

/**
 * 网关限流器热路径基准（T3 新增能力）。
 * <p>
 * <b>为什么必测</b>：限流判定在<b>每条客户端消息</b>上执行。
 * 3000 同时在线 × 入向 5~15 PPS ≈ 每秒 1.5~4.5 万次调用，
 * 且位于 Gateway EventLoop 上——每次多耗 100ns，单核每秒就多烧 4.5ms。
 * <p>
 * 本轮把秒级固定窗口改为<b>毫秒精度分桶滑动窗口</b>（消除 2 倍突发穿透），
 * 代价是每次判定需做「桶索引计算 + 可能的桶老化」。本基准量化该代价。
 * <p>
 * <b>达标线</b>：
 * <ul>
 *   <li>{@code slidingWindowRecord} 单次 &lt; 50ns（纯算术 + 数组访问，无分配）</li>
 *   <li>相比旧的秒级窗口（{@code legacySecondWindow} 对照组）开销增幅应 &lt; 2 倍绝对值仍在纳秒级</li>
 * </ul>
 * <p>
 * 运行方式：
 * <pre>
 *   mvn -pl benchmark package -DskipTests
 *   java -jar benchmark/target/benchmarks.jar RateLimiterBenchmark
 * </pre>
 *
 * @author playmore
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Thread)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgs = {"-Xms512m", "-Xmx512m"})
public class RateLimiterBenchmark {

    /** 窗口分桶数（默认 10 桶 = 每桶 100ms）。 */
    @Param({"10", "20"})
    public int buckets;

    private SlidingWindowCounter counter;
    private RateLimitConfig config;
    private long clock;

    /** 旧实现对照：秒级固定窗口状态。 */
    private long legacyWindowStart;
    private int legacyCount;

    @Setup(Level.Trial)
    public void setup() {
        config = RateLimitConfig.of(true, Integer.MAX_VALUE, 1000L, buckets, 3);
        counter = new SlidingWindowCounter(config.buckets(), config.bucketSpanMs());
        clock = System.currentTimeMillis();
    }

    /**
     * 基准：新实现——毫秒分桶滑动窗口记录一次消息。
     * <p>时间单调推进，模拟真实消息流（每次 +1ms，会周期性触发桶老化）。
     */
    @Benchmark
    public void slidingWindowRecord(Blackhole bh) {
        bh.consume(counter.recordAndGet(clock++));
    }

    /**
     * 基准：同一毫秒内的高频突发（不触发桶老化的最快路径）。
     */
    @Benchmark
    public void slidingWindowSameMillis(Blackhole bh) {
        bh.consume(counter.recordAndGet(clock));
    }

    /**
     * 基准：只读查询窗口总量（需遍历全部桶，比 record 慢，仅用于观测）。
     */
    @Benchmark
    public void slidingWindowQuery(Blackhole bh) {
        bh.consume(counter.currentTotal(clock));
    }

    /**
     * 对照组：旧的秒级固定窗口实现（存在 2 倍突发穿透缺陷）。
     * <p>
     * 保留此基准是为了量化「修正安全缺陷的性能代价」——
     * 若新实现开销远高于此，需要重新权衡桶数配置。
     */
    @Benchmark
    public void legacySecondWindow(Blackhole bh) {
        long nowSecond = clock++ / 1000;
        if (nowSecond != legacyWindowStart) {
            legacyWindowStart = nowSecond;
            legacyCount = 1;
        } else {
            legacyCount++;
        }
        bh.consume(legacyCount);
    }

    /**
     * 基准：配置读取（单例缓存，验证无隐藏开销）。
     */
    @Benchmark
    public void configAccess(Blackhole bh) {
        bh.consume(config.maxMsgPerWindow());
        bh.consume(config.bucketSpanMs());
    }

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(RateLimiterBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
