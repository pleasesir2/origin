package org.playmore.common.transport.grpc.router;

import org.junit.Test;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.discovery.ServiceMetadataKeys;
import org.playmore.common.transport.grpc.cluster.ClusterStrategy;
import org.playmore.common.transport.proto.ServerType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * RPC 路由层「能力矩阵」总验证。
 * <p>
 * 背景：REFACTOR_LOG #40 将旧 {@code RouteStrategy} 体系（{@code AbstractRouteStrategy} /
 * {@code RouteStrategyFactory} / {@code RoutePlan}）整体替换为
 * {@link LoadBalancer} + {@link ServiceDirectory} + {@link ServiceSelector} +
 * {@link InvocationPlan} / {@link InvocationRoute} 新体系（删 7 类 / 增 20+ 类）。
 * 本类作为该次架构级重构后的<b>唯一集成级能力入口</b>，逐项锁定不可回退的行为契约，
 * 与各单点测试（{@code LoadBalancerTest} / {@code ServiceDirectoryTest} /
 * {@code InvocationRouteTest} / {@code HealthRoutingModesTest}）互补。
 * <p>
 * 覆盖 6 组能力：
 * <ol>
 *   <li>负载均衡工厂：三种合法算法可创建、非法名（含已删除的 {@code direct}）必须快速失败</li>
 *   <li>选择器契约：serverType 校验、group 缺省归一、tags 缺省归一、非法字符拒绝</li>
 *   <li>服务目录：快照不可变、按 group/version/tags 过滤、直连寻址、下线摘除</li>
 *   <li>三种负载均衡语义：轮询均摊、最少活跃避让、一致性哈希稳定与节点变动后的重映射</li>
 *   <li>调用路由：三种 {@link RouteMode} 语义、proto 双向转换保真、亲和键改写</li>
 *   <li>无可用节点：异常携带完整诊断四元组</li>
 * </ol>
 *
 * @author playmore
 */
public class ServiceRouterCapabilityTest {

    // ==================== 1. 负载均衡工厂 ====================

    /**
     * 三种合法算法均可创建，且 name() 自述与工厂键一致（配置项 load-balance 的取值契约）。
     */
    @Test
    public void factoryShouldCreateAllSupportedBalancers() {
        assertEquals(RoundRobinRouteStrategy.NAME, LoadBalancerFactory.create("round_robin").name());
        assertEquals(LeastActiveRouteStrategy.NAME, LoadBalancerFactory.create("least_active").name());
        assertEquals(ConsistentHashRouteStrategy.NAME, LoadBalancerFactory.create("consistent_hash").name());
    }

    /**
     * 空值/空白归一为默认轮询；大小写与首尾空白不敏感（避免配置书写差异导致启动失败）。
     */
    @Test
    public void factoryShouldNormalizeBlankAndCase() {
        assertEquals(RoundRobinRouteStrategy.NAME, LoadBalancerFactory.create(null).name());
        assertEquals(RoundRobinRouteStrategy.NAME, LoadBalancerFactory.create("").name());
        assertEquals(RoundRobinRouteStrategy.NAME, LoadBalancerFactory.create("   ").name());
        assertEquals(LeastActiveRouteStrategy.NAME, LoadBalancerFactory.create("  LEAST_ACTIVE  ").name());
    }

    /**
     * 回归护栏：{@code direct} 是旧体系的「路由策略」，新体系中它是 {@link RouteMode#DIRECT}
     * 而非负载均衡算法，必须继续被工厂拒绝，防止重构回退时被误当作 LB 名称接受。
     */
    @Test
    public void factoryShouldRejectRemovedAndUnknownAlgorithms() {
        assertThrows(IllegalArgumentException.class, () -> LoadBalancerFactory.create("direct"));
        assertThrows(IllegalArgumentException.class, () -> LoadBalancerFactory.create("random"));
        assertThrows(IllegalArgumentException.class, () -> LoadBalancerFactory.create("weighted"));
    }

    // ==================== 2. 选择器契约 ====================

    /**
     * 未指定 group / tags 时归一为默认值，version 允许为 null（表示不限版本）。
     */
    @Test
    public void selectorShouldNormalizeOptionalDimensions() {
        ServiceSelector selector = ServiceSelector.of(ServerType.GAME);

        assertEquals(ServiceGroup.DEFAULT, selector.group());
        assertEquals(ServiceInstance.DEFAULT_GROUP, selector.group().value());
        assertEquals(RouteTags.EMPTY, selector.tags());
        assertNull(selector.version());

        // 显式传 null 的 group / tags 同样归一，避免调用方到处判空
        ServiceSelector explicitNulls = new ServiceSelector(ServerType.GAME, null, null, null);
        assertEquals(ServiceGroup.DEFAULT, explicitNulls.group());
        assertEquals(RouteTags.EMPTY, explicitNulls.tags());
    }

    /**
     * serverType 是路由的第一维度，未指定/未识别必须快速失败而非静默路由到错误集群。
     */
    @Test
    public void selectorShouldRejectIllegalServerType() {
        assertThrows(IllegalArgumentException.class,
                () -> new ServiceSelector(null, ServiceGroup.DEFAULT, null, RouteTags.EMPTY));
        assertThrows(IllegalArgumentException.class,
                () -> new ServiceSelector(ServerType.SERVER_TYPE_UNSPECIFIED, ServiceGroup.DEFAULT, null, RouteTags.EMPTY));
        assertThrows(IllegalArgumentException.class,
                () -> new ServiceSelector(ServerType.UNRECOGNIZED, ServiceGroup.DEFAULT, null, RouteTags.EMPTY));
    }

    /**
     * group / version / tagKey 的字符与空值约束：etcd key 与标签表达式的分隔符不可混入。
     */
    @Test
    public void valueObjectsShouldEnforceCharacterConstraints() {
        // group 归一：null / 空白 → default；'/' 会破坏 etcd key 结构
        assertEquals(ServiceInstance.DEFAULT_GROUP, new ServiceGroup(null).value());
        assertEquals(ServiceInstance.DEFAULT_GROUP, new ServiceGroup("  ").value());
        assertEquals("gray", new ServiceGroup("  gray  ").value());
        assertThrows(IllegalArgumentException.class, () -> new ServiceGroup("a/b"));

        // version 语义上「要么不写，要么有效」，不接受空串
        assertEquals("1.0", new ServiceVersion(" 1.0 ").value());
        assertThrows(IllegalArgumentException.class, () -> new ServiceVersion(null));
        assertThrows(IllegalArgumentException.class, () -> new ServiceVersion(" "));

        // tagKey 不能含 '='，否则 k=v 表达式无法解析
        assertEquals("zone", new RouteTagKey(" zone ").value());
        assertThrows(IllegalArgumentException.class, () -> new RouteTagKey("a=b"));
        assertThrows(IllegalArgumentException.class, () -> new RouteTagKey(null));

        // RouteTags 字符串双向转换保真
        RouteTags tags = RouteTags.fromStrings(Map.of("zone", "a"));
        assertEquals(Map.of("zone", "a"), tags.toStrings());
        assertTrue(RouteTags.EMPTY.values().isEmpty());
    }

    // ==================== 3. 服务目录 ====================

    /**
     * 目录发布的快照必须是不可变的：已发出的快照不因后续 upsert 而变化，
     * 保证调用中途的候选集稳定（一次调用只看一个快照）。
     */
    @Test
    public void directoryShouldPublishImmutableSnapshots() {
        ServiceDirectory directory = new ServiceDirectory();
        EndpointSnapshot empty = directory.snapshot();
        assertEquals(0, empty.byKey().size());

        EndpointSnapshot afterFirst = directory.upsert(node("default", 1, Map.of()));
        EndpointSnapshot afterSecond = directory.upsert(node("default", 2, Map.of()));

        // 旧快照不受后续变更影响
        assertEquals(0, empty.byKey().size());
        assertEquals(1, afterFirst.byKey().size());
        assertEquals(2, afterSecond.byKey().size());

        // 快照集合本身不可写
        assertThrows(UnsupportedOperationException.class,
                () -> afterSecond.byKey().put(new NodeKey(ServerType.GAME, "default", 3), node("default", 3, Map.of())));
    }

    /**
     * 候选过滤三维度组合：group 隔离、version 精确匹配、tags 子集匹配。
     */
    @Test
    public void directoryShouldFilterByGroupVersionAndTags() {
        ServiceDirectory directory = new ServiceDirectory();
        directory.upsert(node("default", 1, Map.of(
                ServiceMetadataKeys.VERSION, "1.0", ServiceMetadataKeys.tag("zone"), "a")));
        directory.upsert(node("default", 2, Map.of(
                ServiceMetadataKeys.VERSION, "2.0", ServiceMetadataKeys.tag("zone"), "b")));
        EndpointSnapshot snapshot = directory.upsert(node("gray", 3, Map.of(
                ServiceMetadataKeys.VERSION, "2.0", ServiceMetadataKeys.tag("zone"), "a")));

        // group 隔离：default 组不含 gray 节点
        assertEquals(2, snapshot.candidates("default", null, Map.of()).size());
        assertEquals(1, snapshot.candidates("gray", null, Map.of()).size());

        // version 精确匹配
        assertEquals(1, snapshot.candidates("default", "1.0", Map.of()).size());
        assertEquals(0, snapshot.candidates("default", "9.9", Map.of()).size());

        // tags 匹配 + 组合过滤
        assertEquals(1, snapshot.candidates("default", null, Map.of("zone", "a")).size());
        assertEquals(0, snapshot.candidates("default", "1.0", Map.of("zone", "b")).size());
        assertEquals(1, snapshot.candidates("gray", "2.0", Map.of("zone", "a")).size());
    }

    /**
     * 直连寻址命中/未命中，以及节点下线后必须从候选与直连两条路径同时摘除
     * （健康检查摘除不健康节点依赖此语义）。
     */
    @Test
    public void directoryShouldSupportDirectLookupAndRemoval() {
        ServiceDirectory directory = new ServiceDirectory();
        RouteNode target = node("default", 1, Map.of());
        directory.upsert(target);
        EndpointSnapshot withNode = directory.upsert(node("default", 2, Map.of()));

        assertEquals(target.nodeKey(), withNode.direct(target.nodeKey()).nodeKey());
        assertNull(withNode.direct(new NodeKey(ServerType.GAME, "default", 99)));
        assertNull(withNode.direct(new NodeKey(ServerType.CHAT, "default", 1)));

        EndpointSnapshot afterRemove = directory.remove(target.nodeKey());
        assertNull(afterRemove.direct(target.nodeKey()));
        assertEquals(1, afterRemove.candidates("default", null, Map.of()).size());
        // 已发布的旧快照仍保留下线前视图（不可变性）
        assertNotNull(withNode.direct(target.nodeKey()));
    }

    /**
     * 空目录：候选为空集合而非 null，调用方无需判空（交由上层抛 NoAvailableNode）。
     */
    @Test
    public void emptySnapshotShouldYieldEmptyCandidates() {
        assertTrue(EndpointSnapshot.EMPTY.candidates("default", null, Map.of()).isEmpty());
        assertNull(EndpointSnapshot.EMPTY.direct(new NodeKey(ServerType.GAME, "default", 1)));
    }

    // ==================== 4. 三种负载均衡语义 ====================

    /**
     * 轮询：连续选择应均摊到全部候选，不出现固定偏向单节点。
     */
    @Test
    public void roundRobinShouldSpreadAcrossCandidates() {
        List<RouteNode> candidates = List.of(node("default", 1, Map.of()),
                node("default", 2, Map.of()), node("default", 3, Map.of()));
        LoadBalancer balancer = LoadBalancerFactory.create("round_robin");

        Set<NodeKey> hit = new HashSet<>();
        for (int i = 0; i < 9; i++) {
            hit.add(balancer.select(candidates, null).nodeKey());
        }
        assertEquals(3, hit.size());
    }

    /**
     * 最少活跃：活跃数高的节点被避让；onCallEnd 归还后重新参与竞争。
     * 这是 07-22 重构中「onCallStart/onCallEnd 代理接线」的行为锚点。
     */
    @Test
    public void leastActiveShouldAvoidBusyNodeAndRecoverAfterCallEnd() {
        RouteNode busy = node("default", 1, Map.of());
        RouteNode idle = node("default", 2, Map.of());
        List<RouteNode> candidates = List.of(busy, idle);
        LeastActiveRouteStrategy balancer = new LeastActiveRouteStrategy();

        balancer.onCallStart(busy.nodeKey());
        balancer.onCallStart(busy.nodeKey());
        assertEquals(2, balancer.getActiveCount(busy.nodeKey()));
        assertEquals(0, balancer.getActiveCount(idle.nodeKey()));

        // 忙节点被避让
        for (int i = 0; i < 5; i++) {
            assertEquals(idle.nodeKey(), balancer.select(candidates, null).nodeKey());
        }

        // 归还活跃数后，两者重新等价（不再固定偏向 idle）
        balancer.onCallEnd(busy.nodeKey());
        balancer.onCallEnd(busy.nodeKey());
        assertEquals(0, balancer.getActiveCount(busy.nodeKey()));
        Set<NodeKey> hit = new HashSet<>();
        for (int i = 0; i < 40; i++) {
            hit.add(balancer.select(candidates, null).nodeKey());
        }
        assertEquals(2, hit.size());
    }

    /**
     * 一致性哈希：同一亲和键稳定命中同一节点（玩家亲和的正确性基础）；
     * 不同键应分散；节点集合变化后重新发布快照仍能给出确定结果。
     */
    @Test
    public void consistentHashShouldBeStableAndRemapAfterTopologyChange() {
        RouteNode first = node("default", 1, Map.of());
        RouteNode second = node("default", 2, Map.of());
        EndpointSnapshot snapshot = EndpointSnapshot.of(List.of(first, second));
        ConsistentHashRouteStrategy balancer = new ConsistentHashRouteStrategy();
        balancer.onSnapshot(snapshot);

        List<RouteNode> candidates = snapshot.candidates("default", null, Map.of());
        AffinityKey role = new AffinityKey("role-100");

        NodeKey stable = balancer.select(candidates, role).nodeKey();
        for (int i = 0; i < 20; i++) {
            assertEquals(stable, balancer.select(candidates, role).nodeKey());
        }

        // 不同亲和键应能分散到多个节点（大量取样下不应全部落在同一节点）
        Set<NodeKey> spread = new HashSet<>();
        for (int i = 0; i < 200; i++) {
            spread.add(balancer.select(candidates, new AffinityKey("role-" + i)).nodeKey());
        }
        assertTrue("一致性哈希应能分散不同亲和键, 实际命中节点数=" + spread.size(), spread.size() >= 2);

        // 拓扑收缩到单节点后，结果确定且仍可用（不抛异常、不返回 null）
        EndpointSnapshot shrunk = EndpointSnapshot.of(List.of(first));
        balancer.onSnapshot(shrunk);
        RouteNode selected = balancer.select(shrunk.candidates("default", null, Map.of()), role);
        assertEquals(first.nodeKey(), selected.nodeKey());
    }

    /**
     * 亲和键缺省时（affinity == null）一致性哈希不得崩溃，需退化为可用选择。
     */
    @Test
    public void consistentHashShouldTolerateMissingAffinity() {
        RouteNode only = node("default", 1, Map.of());
        EndpointSnapshot snapshot = EndpointSnapshot.of(List.of(only));
        ConsistentHashRouteStrategy balancer = new ConsistentHashRouteStrategy();
        balancer.onSnapshot(snapshot);

        RouteNode selected = balancer.select(snapshot.candidates("default", null, Map.of()), null);
        assertNotNull(selected);
        assertEquals(only.nodeKey(), selected.nodeKey());
    }

    /**
     * AffinityKey 的 hash 由 value 派生且稳定，等值键必须同 hash
     * （否则一致性哈希在跨进程/跨次调用间不稳定）。
     */
    @Test
    public void affinityKeyHashShouldBeDerivedAndStable() {
        AffinityKey a = new AffinityKey("role-100");
        AffinityKey b = new AffinityKey("role-100");
        assertEquals(a.hash(), b.hash());
        assertEquals(a, b);
    }

    // ==================== 5. 调用路由与 proto 转换 ====================

    /**
     * 三种路由模式的语义标志位互斥且与 proto scope 一一对应。
     */
    @Test
    public void routeModeSemanticsShouldMatchProtoScope() {
        for (RouteMode mode : RouteMode.values()) {
            assertEquals(mode, RouteMode.fromProto(mode.scope()));
        }

        InvocationRoute any = route(RouteMode.ANY, null);
        InvocationRoute direct = route(RouteMode.DIRECT, 1001);
        InvocationRoute all = route(RouteMode.ALL, null);

        assertFalse(any.isDirect());
        assertFalse(any.isBroadcast());
        assertTrue(direct.isDirect());
        assertFalse(direct.isBroadcast());
        assertFalse(all.isDirect());
        assertTrue(all.isBroadcast());
    }

    /**
     * targetServerId 与 mode 的强一致约束：DIRECT 必须给定非负 id，
     * 非 DIRECT 不得携带 id（防止「广播却指定了单节点」这类语义矛盾流入调用链）。
     */
    @Test
    public void routeShouldEnforceTargetServerIdConsistency() {
        assertThrows(IllegalArgumentException.class, () -> route(RouteMode.DIRECT, null));
        assertThrows(IllegalArgumentException.class, () -> route(RouteMode.DIRECT, -1));
        assertThrows(IllegalArgumentException.class, () -> route(RouteMode.ANY, 1001));
        assertThrows(IllegalArgumentException.class, () -> route(RouteMode.ALL, 1001));
        assertThrows(IllegalArgumentException.class,
                () -> new InvocationRoute(null, RouteMode.ANY, null, null));
        assertThrows(IllegalArgumentException.class,
                () -> new InvocationRoute(ServiceSelector.of(ServerType.GAME), null, null, null));
    }

    /**
     * 路由四元组经 proto 往返后完全保真（跨进程携带 route_meta 的正确性基础）。
     */
    @Test
    public void invocationRouteShouldSurviveProtoRoundTrip() {
        ServiceSelector selector = new ServiceSelector(ServerType.GAME, new ServiceGroup("gray"),
                new ServiceVersion("2.0"), RouteTags.fromStrings(Map.of("zone", "a")));
        InvocationRoute origin = new InvocationRoute(selector, RouteMode.DIRECT, 1001,
                new AffinityKey("role-100"));

        InvocationRoute restored = InvocationRoute.fromProto(origin.toProto());

        assertEquals(origin.serverType(), restored.serverType());
        assertEquals(origin.group(), restored.group());
        assertEquals(origin.version(), restored.version());
        assertEquals(origin.tags(), restored.tags());
        assertEquals(origin.mode(), restored.mode());
        assertEquals(origin.targetServerId(), restored.targetServerId());
        assertEquals(origin.hashKey(), restored.hashKey());
    }

    /**
     * withAffinity 为不可变改写：返回新实例且其余维度不变，原实例不受影响。
     */
    @Test
    public void withAffinityShouldReturnModifiedCopy() {
        InvocationRoute origin = route(RouteMode.ANY, null);
        InvocationRoute affine = origin.withAffinity(new AffinityKey("role-7"));

        assertEquals("role-7", affine.hashKey());
        assertEquals(origin.serverType(), affine.serverType());
        assertEquals(origin.group(), affine.group());
        assertEquals(origin.mode(), affine.mode());
        // 原实例未被改写
        assertNull(origin.affinity());
    }

    /**
     * 调用计划承载 interface/method/路由/治理快照（doc/refactor/55 §4.4），
     * 作为 Consumer 代理链的传递单元；必填字段强校验，治理数值校验收口在
     * {@link MethodGovernance}。便捷访问器（{@code cluster()} 等）委托到
     * {@code governance}，保持 ClusterInvoker / RpcCallRuntime 原调用面。
     */
    @Test
    public void invocationPlanShouldCarryInterfaceMethodAndRoute() {
        InvocationRoute r = route(RouteMode.ANY, null);
        MethodGovernance governance = new MethodGovernance(
                ClusterStrategy.FAILFAST, 3000L, 2, true, 1000L, 3);
        InvocationPlan plan = new InvocationPlan("RpcGameService", "login", r, governance);

        assertEquals("RpcGameService", plan.interfaceName());
        assertEquals("login", plan.methodName());
        assertEquals(r, plan.route());
        assertEquals(governance, plan.governance());
        assertEquals(ClusterStrategy.FAILFAST, plan.cluster());
        assertEquals(3000L, plan.timeoutMillis());
        assertEquals(2, plan.retries());
        assertTrue(plan.idempotent());
        assertEquals(1000L, plan.failbackRetryIntervalMillis());
        assertEquals(3, plan.failbackMaxRetries());

        // 必填字段缺失
        assertThrows(IllegalArgumentException.class,
                () -> new InvocationPlan(null, "login", r, governance));
        assertThrows(IllegalArgumentException.class,
                () -> new InvocationPlan("RpcGameService", " ", r, governance));
        assertThrows(IllegalArgumentException.class,
                () -> new InvocationPlan("RpcGameService", "login", null, governance));
        assertThrows(IllegalArgumentException.class,
                () -> new InvocationPlan("RpcGameService", "login", r, null));

        // 治理数值不得为负（校验迁移自原 InvocationPlan，现由 MethodGovernance 承担）
        assertThrows(IllegalArgumentException.class, () -> new MethodGovernance(
                ClusterStrategy.FAILFAST, -1L, 2, true, 1000L, 3));
        assertThrows(IllegalArgumentException.class, () -> new MethodGovernance(
                ClusterStrategy.FAILFAST, 3000L, -1, true, 1000L, 3));
        assertThrows(IllegalArgumentException.class, () -> new MethodGovernance(
                null, 3000L, 2, true, 1000L, 3));
    }

    // ==================== 6. 无可用节点诊断 ====================

    /**
     * 无可用节点异常必须携带完整四元组与排除集，否则线上定位「为什么路由不到」极为困难。
     */
    @Test
    public void noAvailableNodeShouldCarryFullDiagnostics() {
        InvocationRoute r = new InvocationRoute(
                new ServiceSelector(ServerType.GAME, new ServiceGroup("gray"),
                        new ServiceVersion("2.0"), RouteTags.fromStrings(Map.of("zone", "a"))),
                RouteMode.DIRECT, 1001, new AffinityKey("role-100"));
        Set<NodeKey> excluded = Set.of(new NodeKey(ServerType.GAME, "gray", 1001));

        NoAvailableNodeException ex = new NoAvailableNodeException("RpcGameService", r, excluded);

        assertEquals("RpcGameService", ex.interfaceName());
        assertEquals(r, ex.routePlan());
        assertEquals(excluded, ex.excludedNodes());

        String msg = ex.getMessage();
        assertTrue(msg.contains("RpcGameService"));
        assertTrue(msg.contains("gray"));
        assertTrue(msg.contains("2.0"));
        assertTrue(msg.contains("DIRECT"));
        assertTrue(msg.contains("1001"));
        assertTrue(msg.contains("zone"));
        assertTrue(msg.contains("role-100"));

        // 排除集必须是防御性拷贝，外部可变集合的后续修改不得影响异常内容
        Set<NodeKey> mutable = new HashSet<>(excluded);
        NoAvailableNodeException copied = new NoAvailableNodeException("RpcGameService", r, mutable);
        mutable.clear();
        assertEquals(1, copied.excludedNodes().size());
    }

    // ==================== 测试夹具 ====================

    private static InvocationRoute route(RouteMode mode, Integer targetServerId) {
        return new InvocationRoute(ServiceSelector.of(ServerType.GAME), mode, targetServerId, null);
    }

    private static RouteNode node(String group, int serverId, Map<String, String> metadata) {
        NodeKey key = new NodeKey(ServerType.GAME, group, serverId);
        return new RouteNode(key, metadata);
    }

    /** 供未来扩展的候选构造辅助（保持与 ServiceDirectory 迭代顺序无关的断言写法）。 */
    private static List<RouteNode> nodes(int count) {
        List<RouteNode> list = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            list.add(node("default", i, Map.of()));
        }
        return list;
    }
}
