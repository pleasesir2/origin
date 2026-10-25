package org.playmore.benchmark;

import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.playmore.suspension.api.SuspensionScope;
import org.playmore.suspension.bootstrap.ScopeRegistry;

import java.util.concurrent.TimeUnit;

/**
 * 虚拟线程挂起检测（suspension-*）开销基准。
 * <p>
 * <b>为什么必须量化</b>：suspension 三模块通过 Java Agent 在虚拟线程挂起点插桩，
 * 属于「全局植入」型能力。它的价值毋庸置疑（Vert.x 5.0 的 BlockedThreadChecker
 * 明确不监控虚拟线程，此模块补上了可观测性最后一块盲区），
 * 但既然是全局植入，就<b>必须知道它的成本</b>——否则压测时无法判断
 * 「性能不达标」是业务问题还是探针开销。
 * <p>
 * <b>达标线</b>：开启检测 vs 关闭检测，吞吐差应 &lt; 3%。
 * 超过该阈值意味着生产环境应改用采样模式或按需开启。
 * <p>
 * <b>对照组设计</b>：
 * <ul>
 *   <li>{@code baselineNoScope} —— 不开 scope 的裸业务逻辑（基线）</li>
 *   <li>{@code withScopeOpenClose} —— 开关 scope 的完整开销</li>
 *   <li>{@code hookCheckOnly} —— 仅挂起钩子的状态查询开销（最热路径）</li>
 *   <li>{@code nonSuspendingScope} —— 声明为不可挂起的 scope（严格模式开销）</li>
 * </ul>
 * <p>
 * 运行方式：
 * <pre>
 *   mvn -pl benchmark package -DskipTests
 *   # 关闭检测（基线）
 *   java -jar benchmark/target/benchmarks.jar SuspensionOverheadBenchmark
 *   # 开启 Agent 后再跑一次对比
 *   java -javaagent:suspension-agent/target/suspension-agent.jar \
 *        -jar benchmark/target/benchmarks.jar SuspensionOverheadBenchmark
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
public class SuspensionOverheadBenchmark {

    /** 模拟业务计算量：足够小以突出探针开销占比，足够大以避免被 JIT 完全消除。 */
    private static final int WORK_ITERATIONS = 64;

    private int seed;

    @Setup(Level.Trial)
    public void setup() {
        seed = 12345;
    }

    /**
     * 基线：不开任何 scope 的纯业务逻辑。
     * <p>其他基准的结果都应与本项对比，差值即为探针开销。
     */
    @Benchmark
    public void baselineNoScope(Blackhole bh) {
        bh.consume(doWork());
    }

    /**
     * 完整开销：open → 业务 → close（try-with-resources）。
     * <p>这是业务代码接入检测后的真实形态。
     */
    @Benchmark
    public void withScopeOpenClose(Blackhole bh) {
        try (SuspensionScope scope = SuspensionScope.openForTest("bench.logic")) {
            bh.consume(doWork());
            bh.consume(scope.hasSuspended());
        }
    }

    /**
     * 严格模式：声明为「不可挂起」的 scope（违规即抛异常）。
     * <p>用于 Actor 内部等绝对不允许阻塞的路径，开销应与普通 scope 接近。
     */
    @Benchmark
    public void nonSuspendingScope(Blackhole bh) {
        try (SuspensionScope scope = SuspensionScope.openStrictForTest("bench.strict")) {
            bh.consume(doWork());
            bh.consume(scope.suspendCount());
        }
    }

    /**
     * 最热路径：仅查询当前 scope 状态（挂起钩子每次挂起都会走这里）。
     * <p>
     * 这是 Agent 插桩后注入到 JDK 挂起路径的开销，理论上应是一次
     * ThreadLocal/静态字段读取 + 空判，必须在纳秒级。
     */
    @Benchmark
    public void hookCheckOnly(Blackhole bh) {
        bh.consume(ScopeRegistry.current());
    }

    /**
     * scope 内查询状态（业务侧读取检测结果的开销）。
     */
    @Benchmark
    public void scopeStateQuery(Blackhole bh) {
        try (SuspensionScope scope = SuspensionScope.openForTest("bench.query")) {
            bh.consume(scope.hasSuspended());
            bh.consume(scope.suspendCount());
            bh.consume(scope.suspendTypeBits());
        }
    }

    /**
     * 模拟业务计算：简单整数运算，避免分配与内存访问干扰测量。
     */
    private int doWork() {
        int acc = seed;
        for (int i = 0; i < WORK_ITERATIONS; i++) {
            acc = acc * 31 + i;
            acc ^= (acc >>> 7);
        }
        return acc;
    }

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(SuspensionOverheadBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
