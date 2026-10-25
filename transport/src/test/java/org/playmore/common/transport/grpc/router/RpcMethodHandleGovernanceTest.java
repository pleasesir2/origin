package org.playmore.common.transport.grpc.router;

import io.micrometer.core.instrument.Counter;
import io.vertx.core.Vertx;
import io.vertx.grpc.client.GrpcClient;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.RpcMetric;
import org.playmore.common.transport.grpc.cluster.ClusterStrategy;
import org.playmore.common.transport.grpc.proxy.RpcCallRuntime;
import org.playmore.common.transport.grpc.proxy.RpcMethodHandle;
import org.playmore.common.util.VertxHolder;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;

/**
 * 治理快照缓存刷新行为测试（doc/refactor/55 §5 / §12.2/§12.3）。
 * <p>
 * 以 {@code RpcMetric.GOVERNANCE_RESOLVE} 计数器观测解析次数，验证：
 * 稳态零重解析、全局版本单独 bump 只追平版本戳（接口修订未变）、
 * 接口修订变更强制重解析、并发首调双检去重。
 *
 * @author playmore
 */
public class RpcMethodHandleGovernanceTest {

    private static final String IFACE = "HandleGovernanceTestSvc";
    private static final String METHOD = "call";

    private static Vertx vertx;
    private static ServiceRouter router;
    private static RpcCallRuntime runtime;

    @BeforeClass
    public static void setup() {
        // HealthChecker 经 TracedTimer 依赖 VertxHolder.vertx 的周期定时器，测试 JVM 需先初始化；
        // registry=null → etcd 热更新 watcher 启动失败被吞（只关心本地配置路径）
        vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        router = new ServiceRouter(GrpcClient.client(vertx), null);
        runtime = new RpcCallRuntime(IFACE, () -> router);
    }

    @AfterClass
    public static void tearDown() {
        if (vertx != null) {
            vertx.close();
        }
    }

    private static RpcMethodHandle newHandle() {
        return runtime.methodHandle(METHOD, null, null);
    }

    private static double resolveCount() {
        Counter counter = MetricsManager.globalRegistry()
                .find(RpcMetric.GOVERNANCE_RESOLVE.toString())
                .tags("interface", IFACE)
                .counter();
        return counter == null ? 0d : counter.count();
    }

    /** 首次调用解析一次并缓存，稳态直接复用同一快照实例（零重解析）。 */
    @Test
    public void firstResolveThenServedFromSnapshot() {
        RpcMethodHandle handle = newHandle();
        double before = resolveCount();
        MethodGovernance first = handle.governance(router);
        MethodGovernance second = handle.governance(router);
        assertSame(first, second);
        assertEquals(before + 1, resolveCount(), 1e-9);
        // 无配置 → 全局默认（与 MethodGovernanceTest characterization 一致）
        assertEquals(ClusterStrategy.FAILFAST, first.cluster());
    }

    /** 他接口变更引发的全局版本 bump：接口修订未变 → 仅追平版本戳，复用治理对象（doc/55 §5.3）。 */
    @Test
    public void globalVersionBumpAloneRestampsWithoutResolve() {
        RpcMethodHandle handle = newHandle();
        MethodGovernance first = handle.governance(router);
        double afterFirst = resolveCount();
        // 测试 JVM 无 transport.consumers 配置 → 空配置静态重载只 bump 全局版本、不动本接口修订
        router.registerFromConfig();
        MethodGovernance second = handle.governance(router);
        assertSame(first, second);
        assertEquals(afterFirst, resolveCount(), 1e-9);
    }

    /** 接口配置发布（etcd 回调路径）：接口修订 bump → 强制重解析出新快照。 */
    @Test
    public void interfaceRevisionChangeForcesResolve() {
        RpcMethodHandle handle = newHandle();
        MethodGovernance first = handle.governance(router);
        double afterFirst = resolveCount();
        router.publishInterfaceConfigChange(IFACE);
        MethodGovernance second = handle.governance(router);
        assertNotSame(first, second);
        assertEquals(afterFirst + 1, resolveCount(), 1e-9);
        assertEquals(first, second); // 无配置时两次都解析为默认值（record 等值），但实例已刷新
    }

    /** 并发首调：per-handle 双检去重，8 线程同时 miss 只解析一次、拿到同一实例。 */
    @Test
    public void concurrentFirstResolveIsDeduplicated() throws InterruptedException {
        RpcMethodHandle handle = newHandle();
        double before = resolveCount();
        int threads = 8;
        CyclicBarrier barrier = new CyclicBarrier(threads);
        Set<MethodGovernance> results = ConcurrentHashMap.newKeySet();
        Thread[] workers = new Thread[threads];
        for (int i = 0; i < threads; i++) {
            workers[i] = new Thread(() -> {
                try {
                    barrier.await();
                    results.add(handle.governance(router));
                } catch (Exception ignored) {
                    // barrier 中断等失败会体现为结果集合异常
                }
            });
            workers[i].start();
        }
        for (Thread worker : workers) {
            worker.join(10_000);
        }
        // 只解析一次，且所有线程拿到同一实例
        assertEquals(1, results.size());
        assertEquals(before + 1, resolveCount(), 1e-9);
    }
}
