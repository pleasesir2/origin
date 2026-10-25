package org.playmore.benchmark;

import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.playmore.api.circuit.CircuitBreaker;
import org.playmore.api.circuit.OverloadLevel;
import org.playmore.common.groovy.ScriptExecutionGuard;

import java.util.concurrent.TimeUnit;

/**
 * 稳定性防护机制的热路径开销基准（T1~T6 新增能力）。
 * <p>
 * <b>为什么必测</b>：本轮新增的三个防护点都位于<b>每消息 / 每循环</b>级别的热路径上：
 * <ul>
 *   <li>{@link CircuitBreaker#isDegraded()} —— 可丢弃操作的热路径都要判一次</li>
 *   <li>{@link CircuitBreaker#shouldShed(String)} —— 同上，且带指标打点</li>
 *   <li>{@link ScriptExecutionGuard#checkpoint()} —— 注入到 Groovy 脚本<b>每个循环体首部</b>，
 *       正常脚本每帧可能执行数万次</li>
 * </ul>
 * 若这些判定本身开销过大，防护就变成了新的性能问题。本类量化其真实成本。
 * <p>
 * <b>达标线</b>：
 * <ul>
 *   <li>{@code circuitBreakerNormalCheck} 应在<b>纳秒级</b>（一次 volatile 读 + 比较）</li>
 *   <li>{@code guardCheckpointUnguarded} 应在纳秒级（未设限时为空操作）</li>
 *   <li>{@code guardCheckpointGuarded} 单次 &lt; 100ns（含一次 nanoTime 调用）</li>
 * </ul>
 * <p>
 * 运行方式：
 * <pre>
 *   mvn -pl benchmark package -DskipTests
 *   java -jar benchmark/target/benchmarks.jar StabilityGuardBenchmark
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
public class StabilityGuardBenchmark {

    @Setup(Level.Trial)
    public void setup() {
        CircuitBreaker.resetForTest();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        CircuitBreaker.resetForTest();
        ScriptExecutionGuard.exit();
    }

    // ==================== 过载保护判定 ====================

    /**
     * 基准：NORMAL 状态下的降级判定（最常见路径，99.99% 的时间都走这里）。
     * <p>应为一次 volatile 字段读 + 枚举比较，纳秒级。
     */
    @Benchmark
    public void circuitBreakerNormalCheck(Blackhole bh) {
        bh.consume(CircuitBreaker.isDegraded());
    }

    /**
     * 基准：CRITICAL 判定（登录准入路径）。
     */
    @Benchmark
    public void circuitBreakerCriticalCheck(Blackhole bh) {
        bh.consume(CircuitBreaker.isCritical());
    }

    /**
     * 基准：NORMAL 状态下 shouldShed 的快速返回路径（不触发指标打点）。
     */
    @Benchmark
    public void shouldShedFastPath(Blackhole bh) {
        bh.consume(CircuitBreaker.shouldShed("optional.work"));
    }

    /**
     * 基准：等级读取（供 GM/监控使用，非热路径但需确认无隐藏开销）。
     */
    @Benchmark
    public void levelRead(Blackhole bh) {
        bh.consume(CircuitBreaker.level());
    }

    // ==================== 脚本执行守卫 ====================

    /**
     * 基准：未设限时的 checkpoint（本地可信脚本路径 / 超时关闭时）。
     * <p>应为一次 ThreadLocal 读 + null 判，纳秒级。
     */
    @Benchmark
    public void guardCheckpointUnguarded(Blackhole bh) {
        ScriptExecutionGuard.exit();
        ScriptExecutionGuard.checkpoint();
        bh.consume(1);
    }

    /**
     * 基准：受限状态下的 checkpoint（远程脚本路径的真实开销）。
     * <p>
     * 含一次 ThreadLocal 读 + 计数自增 + {@code nanoTime()} 调用，
     * 这是注入到脚本每个循环体首部的成本。
     */
    @Benchmark
    public void guardCheckpointGuarded(Blackhole bh) {
        // 用足够长的超时，确保基准期间不会抛异常
        ScriptExecutionGuard.enter(3_600_000L);
        ScriptExecutionGuard.checkpoint();
        bh.consume(ScriptExecutionGuard.remainingNanos());
    }

    /**
     * 基准：enter/exit 成对开销（每次脚本执行一次，非热路径）。
     */
    @Benchmark
    public void guardEnterExit(Blackhole bh) {
        ScriptExecutionGuard.enter(1000L);
        bh.consume(ScriptExecutionGuard.isGuarded());
        ScriptExecutionGuard.exit();
    }

    // ==================== 降级状态下的开销（对照） ====================

    /**
     * 单独的降级态基准：验证进入降级后 shouldShed 的指标打点开销可接受。
     * <p>
     * 使用独立 State 避免污染其他基准的 NORMAL 假设。
     */
    @State(Scope.Thread)
    public static class DegradedState {
        @Setup(Level.Trial)
        public void setUp() {
            CircuitBreaker.trip(OverloadLevel.DEGRADED, "benchmark", "bench");
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            CircuitBreaker.resetForTest();
        }
    }

    /**
     * 基准：降级态下 shouldShed（含 Micrometer 计数器打点）。
     * <p>
     * 该路径只在真实过载时走到，但需确认「降级本身不会成为二次雪崩源」。
     */
    @Benchmark
    public void shouldShedDegradedWithMetrics(DegradedState state, Blackhole bh) {
        bh.consume(CircuitBreaker.shouldShed("optional.work"));
    }

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(StabilityGuardBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }
}
