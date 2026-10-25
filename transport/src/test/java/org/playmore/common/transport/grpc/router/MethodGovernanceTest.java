package org.playmore.common.transport.grpc.router;

import org.junit.Test;
import org.playmore.common.transport.grpc.cluster.ClusterStrategy;
import org.playmore.common.transport.grpc.config.EtcdConfigWatcher.ConfigOverride;
import org.playmore.common.transport.grpc.router.TransportConsumerConfig.ConsumerEntry;
import org.playmore.common.transport.grpc.router.TransportConsumerConfig.MethodConfig;
import org.playmore.common.transport.proto.ServerType;

import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * 一次性治理解析的优先级 characterization 测试（doc/refactor/55 §6 / §12.1）。
 * <p>
 * 在重构前先把 6 项参数的「动态方法级 &gt; 动态接口级 &gt; 静态方法级 &gt; 静态接口级 &gt;
 * 全局默认」覆盖关系锁死，防止性能优化意外改变治理语义。入参经
 * {@link ServiceRouter#resolveGovernance(ConfigOverride, ConsumerEntry, String)}
 * 纯函数形态直接构造，无需实例化 router。
 *
 * @author playmore
 */
public class MethodGovernanceTest {

    private static final String METHOD = "call";

    private static ConsumerEntry entry(ClusterStrategy cluster, long timeout, int retries,
                                       boolean idempotent, MethodConfig methodOverride) {
        return new ConsumerEntry("org.playmore.common.transport.proto.RpcGameServiceGrpcClient",
                "RpcGameService", List.of(ServerType.GAME), "default", "round_robin",
                cluster, timeout, retries, idempotent, 7000, 4,
                methodOverride == null ? Map.of() : Map.of(METHOD, methodOverride));
    }

    private static MethodConfig method(Long timeout, ClusterStrategy cluster,
                                       Integer retries, Boolean idempotent) {
        return new MethodConfig(timeout, cluster, retries, idempotent);
    }

    /** 无任何配置 → 全局默认（与旧逐项 getter 默认值一致）。 */
    @Test
    public void noConfigFallsBackToGlobalDefaults() {
        MethodGovernance g = ServiceRouter.resolveGovernance(null, null, METHOD);
        assertEquals(ClusterStrategy.FAILFAST, g.cluster());
        assertEquals(0L, g.timeoutMillis());
        assertEquals(2, g.retries());
        assertFalse(g.idempotent());
        assertEquals(5000L, g.failbackRetryIntervalMillis());
        assertEquals(3, g.failbackMaxRetries());
    }

    /** 仅静态接口级配置生效（含 failback 两项）。 */
    @Test
    public void staticInterfaceConfigApplies() {
        MethodGovernance g = ServiceRouter.resolveGovernance(null,
                entry(ClusterStrategy.FAILOVER, 5000, 1, true, null), METHOD);
        assertEquals(ClusterStrategy.FAILOVER, g.cluster());
        assertEquals(5000L, g.timeoutMillis());
        assertEquals(1, g.retries());
        assertTrue(g.idempotent());
        assertEquals(7000L, g.failbackRetryIntervalMillis());
        assertEquals(4, g.failbackMaxRetries());
    }

    /** 静态方法级覆盖静态接口级（6 项中 4 项有方法级通道）。 */
    @Test
    public void staticMethodOverrideWins() {
        MethodGovernance g = ServiceRouter.resolveGovernance(null,
                entry(ClusterStrategy.FAILOVER, 5000, 1, false,
                        method(1000L, ClusterStrategy.FAILSAFE, 3, true)), METHOD);
        assertEquals(ClusterStrategy.FAILSAFE, g.cluster());
        assertEquals(1000L, g.timeoutMillis());
        assertEquals(3, g.retries());
        assertTrue(g.idempotent());
    }

    /** 动态接口级覆盖静态方法级（etcd 运行期覆盖优先于打包期配置）。 */
    @Test
    public void dynamicInterfaceOverridesStaticEverything() {
        ConfigOverride dynamic = new ConfigOverride(2000L, ClusterStrategy.FAILBACK, 5, Map.of());
        MethodGovernance g = ServiceRouter.resolveGovernance(dynamic,
                entry(ClusterStrategy.FAILOVER, 5000, 1, false,
                        method(1000L, ClusterStrategy.FAILSAFE, 3, true)), METHOD);
        assertEquals(ClusterStrategy.FAILBACK, g.cluster());
        assertEquals(2000L, g.timeoutMillis());
        assertEquals(5, g.retries());
        // idempotent 无动态接口级通道 → 静态方法级仍生效
        assertTrue(g.idempotent());
    }

    /** 动态方法级最高优先。 */
    @Test
    public void dynamicMethodOverrideWins() {
        ConfigOverride dynamic = new ConfigOverride(2000L, ClusterStrategy.FAILBACK, 5,
                Map.of(METHOD, method(300L, ClusterStrategy.FAILFAST, 7, false)));
        MethodGovernance g = ServiceRouter.resolveGovernance(dynamic,
                entry(ClusterStrategy.FAILOVER, 5000, 1, true,
                        method(1000L, ClusterStrategy.FAILSAFE, 3, true)), METHOD);
        assertEquals(ClusterStrategy.FAILFAST, g.cluster());
        assertEquals(300L, g.timeoutMillis());
        assertEquals(7, g.retries());
        assertFalse(g.idempotent());
    }

    /** 逐字段独立：动态方法级只声明了 timeout，其余字段继续沿链回退。 */
    @Test
    public void perFieldIndependentResolution() {
        ConfigOverride dynamic = new ConfigOverride(2000L, ClusterStrategy.FAILBACK, 5,
                Map.of(METHOD, method(300L, null, null, null)));
        MethodGovernance g = ServiceRouter.resolveGovernance(dynamic,
                entry(ClusterStrategy.FAILOVER, 5000, 1, true, null), METHOD);
        assertEquals(ClusterStrategy.FAILBACK, g.cluster());
        assertEquals(300L, g.timeoutMillis());
        assertEquals(5, g.retries());
        assertTrue(g.idempotent());
    }

    /** 未知方法：方法级覆盖全部失效，走接口级链。 */
    @Test
    public void unknownMethodIgnoresMethodOverrides() {
        ConfigOverride dynamic = new ConfigOverride(2000L, ClusterStrategy.FAILBACK, 5,
                Map.of(METHOD, method(300L, ClusterStrategy.FAILFAST, 7, false)));
        MethodGovernance g = ServiceRouter.resolveGovernance(dynamic,
                entry(ClusterStrategy.FAILOVER, 5000, 1, false, null), "notDeclared");
        assertEquals(ClusterStrategy.FAILBACK, g.cluster());
        assertEquals(2000L, g.timeoutMillis());
        assertEquals(5, g.retries());
        assertFalse(g.idempotent());
    }

    /** failback 两项只有静态接口级与全局默认两个层级（无动态/方法级通道）。 */
    @Test
    public void failbackOnlyFromStaticOrGlobal() {
        ConfigOverride dynamic = new ConfigOverride(2000L, null, null, Map.of());
        MethodGovernance withStatic = ServiceRouter.resolveGovernance(dynamic,
                entry(ClusterStrategy.FAILOVER, 5000, 1, false, null), METHOD);
        assertEquals(7000L, withStatic.failbackRetryIntervalMillis());
        assertEquals(4, withStatic.failbackMaxRetries());

        MethodGovernance noStatic = ServiceRouter.resolveGovernance(dynamic, null, METHOD);
        assertEquals(5000L, noStatic.failbackRetryIntervalMillis());
        assertEquals(3, noStatic.failbackMaxRetries());
    }

    /** MethodGovernance 自身的参数合法性校验（校验迁自原 InvocationPlan 构造器）。 */
    @Test
    public void governanceRejectsInvalidValues() {
        assertThrows(IllegalArgumentException.class,
                () -> new MethodGovernance(null, 1, 1, false, 1, 1));
        assertThrows(IllegalArgumentException.class,
                () -> new MethodGovernance(ClusterStrategy.FAILFAST, -1, 1, false, 1, 1));
        assertThrows(IllegalArgumentException.class,
                () -> new MethodGovernance(ClusterStrategy.FAILFAST, 1, -1, false, 1, 1));
        assertThrows(IllegalArgumentException.class,
                () -> new MethodGovernance(ClusterStrategy.FAILFAST, 1, 1, false, -1, 1));
        assertThrows(IllegalArgumentException.class,
                () -> new MethodGovernance(ClusterStrategy.FAILFAST, 1, 1, false, 1, -1));
    }
}
