package org.playmore.benchmark.transport;

import io.vertx.core.Vertx;
import io.vertx.grpc.client.GrpcClient;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.playmore.common.transport.grpc.proxy.RpcCallRuntime;
import org.playmore.common.transport.grpc.proxy.RpcMethodHandle;
import org.playmore.common.transport.grpc.router.MethodGovernance;
import org.playmore.common.transport.grpc.router.ServiceRouter;
import org.playmore.common.util.VertxHolder;

import java.util.concurrent.TimeUnit;

/**
 * 治理配置热路径基准（doc/refactor/55 §13.1）。
 * <p>
 * 对比三条路径（无任何接口配置的默认值场景，Map 均为空表）：
 * legacySixLookups —— 旧逐项 getter ×6（改造前每次 RPC 的固定成本）；
 * resolveGovernanceOneShot —— 新一次性解析（慢路径：首调/配置变更）；
 * cachedGovernance —— 句柄快照命中（稳态热路径）。
 * 运行：mvn -pl benchmark package -DskipTests 后
 * java -jar benchmark/target/benchmarks.jar RpcGovernanceBenchmark
 *
 * @author playmore
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgs = {"-Xms512m", "-Xmx512m"})
public class RpcGovernanceBenchmark {

    private static final String IFACE = "BenchGovernanceSvc";
    private static final String METHOD = "call";

    private Vertx vertx;
    private ServiceRouter router;
    private RpcMethodHandle handle;

    @Setup(Level.Trial)
    public void setup() {
        // HealthChecker 依赖 VertxHolder.vertx 的周期定时器；registry=null → etcd watcher 失败被吞
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        router = new ServiceRouter(GrpcClient.client(vertx), null);
        RpcCallRuntime runtime = new RpcCallRuntime(IFACE, () -> router);
        handle = runtime.methodHandle(METHOD, null, null);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        if (vertx != null) {
            vertx.close();
        }
    }

    /** 基线：旧 6 次逐项查找（改造前每次 RPC 的治理读取成本）。 */
    @Benchmark
    public void legacySixLookups(Blackhole bh) {
        bh.consume(router.getClusterStrategy(IFACE, METHOD));
        bh.consume(router.getTimeout(IFACE, METHOD));
        bh.consume(router.getRetries(IFACE, METHOD));
        bh.consume(router.isIdempotent(IFACE, METHOD));
        bh.consume(router.getFailbackRetryInterval(IFACE));
        bh.consume(router.getFailbackMaxRetries(IFACE));
    }

    /** 新一次性解析（慢路径：首调 / 配置版本变更时触发）。 */
    @Benchmark
    public MethodGovernance resolveGovernanceOneShot() {
        return router.resolveGovernance(IFACE, METHOD);
    }

    /** 稳态热路径：句柄快照命中（版本一致 → 直接复用）。 */
    @Benchmark
    public MethodGovernance cachedGovernance() {
        return handle.governance(router);
    }

    /** 全局版本每次 bump（他接口变更风暴）：接口修订未变 → 仅追平版本戳（doc/55 §5.3）。 */
    @Benchmark
    public MethodGovernance restampOnGlobalVersionBump() {
        router.registerFromConfig(); // 空配置静态重载 = 纯全局版本 bump
        return handle.governance(router);
    }
}
