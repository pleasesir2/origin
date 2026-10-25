package org.playmore.common.transport.grpc.router;

import io.vertx.core.net.SocketAddress;
import io.vertx.grpc.client.GrpcClient;
import lombok.Getter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.discovery.ServerTypes;
import org.playmore.common.transport.discovery.ServiceMetadataKeys;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.grpc.EtcdServiceRegistry;
import org.playmore.common.transport.grpc.cluster.ClusterStrategy;
import org.playmore.common.transport.grpc.config.EtcdConfigWatcher;
import org.playmore.common.transport.grpc.config.EtcdConfigWatcher.ConfigOverride;
import org.playmore.common.transport.grpc.health.HealthChecker;
import org.playmore.common.transport.grpc.router.TransportConsumerConfig.ConsumerEntry;
import org.playmore.common.transport.grpc.router.TransportConsumerConfig.MethodConfig;
import org.playmore.common.transport.proto.ServerType;

import java.util.Collection;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 接口级服务路由器（增强版，对标 Dubbo Directory + Router + LoadBalance）
 * <p>
 * 核心设计：<b>物理连接按 Provider 节点共享，路由策略按接口独立配置</b>。
 * <p>
 * 增强能力（对标 Dubbo）：
 * <ul>
 *   <li><b>健康检查</b>：调用失败自动计数，达到阈值临时摘除节点，后台探活恢复</li>
 *   <li><b>接口级治理配置</b>：每个接口独立配置 cluster/timeout/retries</li>
 *   <li><b>配置热更新</b>：通过 etcd Watch 实时更新治理参数，无需重启</li>
 *   <li><b>优雅停服</b>：shutdown 时等待 in-flight 请求完成</li>
 * </ul>
 * <p>
 * 配置示例（各模块 application.conf）：
 * <pre>
 * transport {
 *   server-type = "gateway"
 *   group = "default"                  # 当前节点的服务分组（对标 Dubbo group，用于环境隔离/灰度发布）
 *
 *   # 健康检查配置
 *   health-check {
 *     failure-threshold = 3        # 连续失败多少次后临时摘除
 *     check-interval-seconds = 10  # 探活间隔（秒）
 *   }
 *
 *   # 优雅停服等待时间（秒）
 *   shutdown-wait-seconds = 3
 *
 *   consumers = [
 *     {
 *       grpc-class = "org.playmore.common.transport.proto.RpcGameServiceGrpc"
 *       providers = ["game"]
 *       group = "default"
 *       load-balance = "round_robin"
 *       cluster = "failfast"
 *       timeout = 5000
 *       retries = 2
 *     }
 *   ]
 * }
 * </pre>
 * <p>
 * <b>接口 1:N</b>（一个接口由多种 serverType 提供，如 RpcGroovyService 同时部署在 game/chat）：
 * <pre>
 * consumers = [
 *   {
 *     grpc-class = "org.playmore.common.transport.proto.RpcGroovyServiceGrpc"
 *     providers = ["game", "chat"]
 *     load-balance = "round_robin"
 *   }
 * ]
 * </pre>
 * 每个 (接口, serverType) 组合持有独立的 ServiceBinding、目录和 LoadBalancer。
 * 调用侧必须通过强类型路由计划显式指定 `serverType`。
 *
 * @author zhangpeng
 */
public class ServiceRouter {

    private static final Logger log = LogManager.getLogger(ServiceRouter.class);


    /**
     * -- GETTER --
     *  获取底层 Vert.x gRPC Client（供 Vert.x 原生 Client 代理路径使用）
     */
    @Getter
    private final GrpcClient grpcClient;
    private final EtcdServiceRegistry registry;

    /**
     * 节点地址池：NodeKey → SocketAddress。
     * 供 Vert.x 原生 gRPC Client 路径（RpcCallRuntime）按节点寻址使用。
     * （grpc-java Channel 连接池已随旧路径退役：原生 GrpcClient 内部自行管理连接复用。）
     */
    private final ConcurrentHashMap<NodeKey, SocketAddress> addressPool = new ConcurrentHashMap<>();

    /** 强类型接口绑定，避免热路径字符串拼接。 */
    private final ConcurrentHashMap<BindingKey, ServiceBinding> bindings = new ConcurrentHashMap<>();

    /** 接口到 serverType 的映射（1:N）。 */
    private final ConcurrentHashMap<String, Set<ServerType>> interfaceToServerTypes = new ConcurrentHashMap<>();

    /** serverType 到预绑定运行时对象的反向索引。 */
    private final ConcurrentHashMap<ServerType, CopyOnWriteArrayList<ServiceBinding>> bindingsByType =
            new ConcurrentHashMap<>();

    /**
     * 接口级治理配置：interfaceName → ConsumerEntry
     */
    private final ConcurrentHashMap<String, ConsumerEntry> interfaceConfigs = new ConcurrentHashMap<>();

    /**
     * 治理配置全局版本（doc/refactor/55 §5.1）。
     * <p>
     * 任一配置发布（静态注册 / etcd PUT / DELETE / 停服清理）后递增；
     * {@link org.playmore.common.transport.grpc.proxy.RpcMethodHandle} 热路径只读该值与本地快照比对，版本一致时零 Map 查找。
     * <b>递增顺序必须是：先发布配置 Map → 再更新接口修订 → 最后 bump 全局版本</b>，
     * 保证读到新版本的线程一定能看到对应配置（CHM put 释放语义 + AtomicLong 全栅栏）。
     */
    private final AtomicLong configVersion = new AtomicLong(1L);

    /**
     * 接口级配置修订号（doc/refactor/55 §5.3）：仅该接口配置变更时递增。
     * <p>
     * 全局版本不等但接口修订相等时，句柄只需 O(1) 追平版本戳并复用原
     * {@link MethodGovernance}，避免「任一接口变更导致全系统方法重解析」。
     */
    private final ConcurrentHashMap<String, Long> interfaceConfigRevisions = new ConcurrentHashMap<>();

    /**
     * 连接健康检查器
     * -- GETTER --
     *  获取健康检查器（供 Proxy 调用记录成功/失败）

     */
    @Getter
    private final HealthChecker healthChecker;

    /**
     * etcd 配置热更新监听器
     */
    private EtcdConfigWatcher configWatcher;

    /**
     * 优雅停服等待时间（秒）
     */
    private final int shutdownWaitSeconds;

    public ServiceRouter(GrpcClient grpcClient, EtcdServiceRegistry registry) {
        this.grpcClient = grpcClient;
        this.registry = registry;

        // 从配置加载健康检查参数
        int failureThreshold = AppConfig.getInt("transport.health-check.failure-threshold", 3);
        long checkInterval = AppConfig.getInt("transport.health-check.check-interval-seconds", 10);
        this.healthChecker = new HealthChecker(failureThreshold, checkInterval);

        // 优雅停服等待时间
        this.shutdownWaitSeconds = AppConfig.getInt("transport.shutdown-wait-seconds", 3);

        // 启动健康检查器
        healthChecker.start(new HealthChecker.HealthCheckCallback() {
            @Override
            public void onNodeUnhealthy(NodeKey nodeKey) {
                log.warn("健康检查: 节点 {} 被标记为不健康", nodeKey);
            }

            @Override
            public void onNodeRecovered(NodeKey nodeKey) {
                log.info("健康检查: 节点 {} 已恢复", nodeKey);
            }
        });

        // 启动 etcd 配置热更新监听
        boolean hotReloadEnabled = AppConfig.getBoolean("transport.config-hot-reload", true);
        if (hotReloadEnabled) {
            startConfigWatcher();
        }
    }

    /**
     * 启动 etcd 配置热更新监听器
     * <p>
     * 监听 etcd 中 {@code /namespace/config/transport/{interfaceName}} 前缀的配置变更，
     * 实时更新治理参数（timeout/cluster/retries）。
     * <p>
     * 配置优先级：etcd 动态配置 > application.conf 静态配置 > 全局默认
     */
    private void startConfigWatcher() {
        try {
            configWatcher = new EtcdConfigWatcher(
                    registry.getEtcdClient(),
                    registry.getNamespace(),
                    new EtcdConfigWatcher.ConfigChangeCallback() {
                        @Override
                        public void onConfigChanged(String interfaceName, ConfigOverride override) {
                            // watcher 已先更新 dynamicConfigs，此处按序发布修订与全局版本（doc/55 §5.1）
                            publishInterfaceConfigChange(interfaceName);
                            log.info("配置热更新生效: 接口={}, 配置={}", interfaceName, override);
                        }

                        @Override
                        public void onConfigRemoved(String interfaceName) {
                            publishInterfaceConfigChange(interfaceName);
                            log.info("配置热更新: 接口={} 动态配置已删除，回退到静态配置", interfaceName);
                        }
                    }
            );
            configWatcher.start();
        } catch (Exception e) {
            log.error("配置热更新启动失败（不影响正常服务）: {}", e.getMessage(), e);
        }
    }

    /**
     * 从当前模块的 application.conf 自动注册所有接口路由
     * <p>
     * 读取 {@code transport.consumers} 配置段，为每个 Consumer 接口注册路由策略和治理配置。
     * 此方法由 {@link org.playmore.common.transport.grpc.GrpcTransportLauncher#start()} 调用。
     */
    public void registerFromConfig() {
        List<ConsumerEntry> entries = TransportConsumerConfig.load();
        for (ConsumerEntry entry : entries) {
            // 接口 1:N：为每个 Provider serverType 注册独立的路由策略与 Watch
            for (ServerType serverType : entry.providers()) {
                registerInterface(entry.name(), serverType, entry.group(), entry.loadBalance());
            }
            interfaceConfigs.put(entry.name(), entry);
            interfaceConfigRevisions.merge(entry.name(), 1L, Long::sum);
        }
        // 静态注册即一次配置发布：bump 全局版本，令已存在的句柄快照重新校验（doc/55 §5.1）
        configVersion.incrementAndGet();
    }

    /**
     * 注册一个接口在指定 serverType 下的路由策略，并 Watch 该 serverType 的节点变更
     * <p>
     * 同一 interfaceName 可多次调用本方法注册不同的 serverType（接口 1:N），
     * 每个 (接口, serverType) 组合持有独立的 RouteStrategy 实例。
     * <p>
     * <b>Watch 粒度</b>：serverType 级（同类型所有分组节点都进入策略节点表，按 group 分桶）；
     * 配置 group 记录为 defaultGroup，保证默认选择仍限定在接口配置分组内。
     *
     * @param interfaceName 接口名
     * @param serverType    Provider 服务类型（proto 枚举）
     * @param group         服务分组（对标 Dubbo group，作为该接口的 defaultGroup）
     * @param strategyName  路由策略名称
     */
    public void registerInterface(String interfaceName, ServerType serverType, String group,
                                  String strategyName) {
        LoadBalancer loadBalancer = LoadBalancerFactory.create(strategyName);
        ServiceGroup resolvedGroup = new ServiceGroup(group);
        BindingKey key = new BindingKey(interfaceName, serverType);
        ServiceSelector defaultSelector = new ServiceSelector(
                serverType, resolvedGroup, null, RouteTags.EMPTY);
        ServiceBinding binding = new ServiceBinding(key, defaultSelector,
                new InvocationRoute(defaultSelector, RouteMode.ANY, null, null),
                new ServiceDirectory(), loadBalancer);
        if (bindings.putIfAbsent(key, binding) != null) {
            throw new IllegalArgumentException("重复接口绑定: " + key);
        }
        interfaceToServerTypes.computeIfAbsent(interfaceName, ignored -> ConcurrentHashMap.newKeySet())
                .add(serverType);
        bindingsByType.computeIfAbsent(serverType, ignored -> new CopyOnWriteArrayList<>()).add(binding);

        log.info("接口路由注册: binding={}, group={}, loadBalance={}",
                key, resolvedGroup.value(), loadBalancer.name());

        watchServerType(serverType);
        backfillBinding(binding, serverType);
    }

    /**
     * 用注册中心已缓存的存量节点回填新绑定的接口目录。
     * <p>
     * <b>必要性</b>：serverType 级 Watch 只在首次建立时全量拉取并回调
     * {@code onNodeAdded}。若某接口绑定的注册晚于该 serverType 的首次 Watch
     * （如 consumers 列表中同类型多接口按序注册，或运行期动态注册），
     * 则已在线的存量节点不会再次投递事件，该绑定目录将永远为空，
     * 所有调用（尤其 DIRECT 定向调用）报 NoAvailableNodeException。
     * 此处在注册完成后主动读取缓存补齐；upsert 幂等，与 Watch 增量事件并发安全。
     */
    private void backfillBinding(ServiceBinding binding, ServerType serverType) {
        Collection<ServiceInstance> cached = registry.getCachedInstances(
                ServerTypes.toEtcdName(serverType));
        for (ServiceInstance instance : cached) {
            applyInstanceToBinding(instance, binding);
        }
        if (!cached.isEmpty()) {
            log.info("接口目录初始回填完成: binding={}, 存量节点数={}", binding.key(), cached.size());
        }
    }

    /**
     * 校验并返回显式目标 serverType。
     */
    public ServerType resolveServerType(String interfaceName, ServerType serverType) {
        if (serverType == null || serverType == ServerType.SERVER_TYPE_UNSPECIFIED
                || serverType == ServerType.UNRECOGNIZED) {
            throw new IllegalArgumentException("接口 " + interfaceName + " 必须显式指定有效 serverType");
        }
        Set<ServerType> types = interfaceToServerTypes.get(interfaceName);
        if (types == null || !types.contains(serverType)) {
            throw new IllegalArgumentException("接口 " + interfaceName + " 未注册 serverType=" + serverType);
        }
        return serverType;
    }

    /**
     * 获取接口已注册的所有 serverType（无注册返回空集合）
     */
    public Set<ServerType> getServerTypes(String interfaceName) {
        Set<ServerType> types = interfaceToServerTypes.get(interfaceName);
        return types == null ? Set.of() : Set.copyOf(types);
    }

    /**
     * 解析接口默认路由。单 Provider 接口隐式使用 ANY，多 Provider 接口必须由请求 route_meta 指定类型。
     */
    public InvocationRoute defaultRoute(String interfaceName) {
        ConsumerEntry config = interfaceConfigs.get(interfaceName);
        if (config == null || config.providers().isEmpty()) {
            throw new IllegalStateException("RPC 接口没有 Consumer 配置: " + interfaceName);
        }
        if (config.providers().size() != 1) {
            throw new IllegalStateException("多 Provider RPC 接口必须在请求 route_meta 中指定 serverType: "
                    + interfaceName + ", providers=" + config.providers());
        }
        ServiceBinding binding = bindings.get(new BindingKey(interfaceName, config.providers().getFirst()));
        if (binding == null) {
            throw new IllegalStateException("RPC 接口绑定尚未注册: " + interfaceName);
        }
        return binding.defaultRoute();
    }

    // ======================== 类型显式路由（接口 1:N 新 API） ========================

    /**
     * 按路由计划选择节点（四元组调用主入口）
     * <p>
     * 优先级（高 → 低）：
     * <ol>
     *   <li>{@code plan.serverId >= 0} → 显式定向：健康检查过滤 + 跨组直达
     *       （显式 serverId 永远优先于一切策略与 group 限定）</li>
     *   <li>否则 → 策略在"四元组过滤后的候选集"内挑选：
     *       group = plan.group 非空优先，否则该接口配置声明的 defaultGroup；
     *       version/tags 参与过滤；hashKey 供 consistent_hash 亲和</li>
     * </ol>
     *
     * @param interfaceName 接口名
     * @param plan          路由计划（不可为 null）
     * @return 选中的 RouteTarget（含 serverId，供 least_active 钩子与健康记录），无可用节点返回 null
     */
    public RouteTarget select(String interfaceName, InvocationRoute plan, Set<NodeKey> excludedNodes) {
        InvocationRoute route = Objects.requireNonNull(plan, "plan");
        ServiceBinding binding = bindingOf(interfaceName, route.serverType());
        if (binding == null) {
            return null;
        }
        String group = route.group() == null || route.group().isBlank()
                ? binding.defaultSelector().group().value() : route.group();
        EndpointSnapshot snapshot = binding.directory().snapshot();
        if (route.isDirect()) {
            NodeKey key = new NodeKey(route.serverType(), group, route.targetServerId());
            RouteNode node = snapshot.direct(key);
            boolean available = node != null && healthChecker.tryAcquire(key);
            MetricsManager.record("rpc.route.candidates", node == null ? 0 : 1,
                    "interface", interfaceName, "mode", route.mode().name());
            MetricsManager.record("rpc.route.healthy", available ? 1 : 0,
                    "interface", interfaceName, "mode", route.mode().name());
            if (available) {
                MetricsManager.increment("rpc.route.selected", "interface", interfaceName,
                        "mode", route.mode().name(), "loadBalance", "direct");
                return new RouteTarget(key);
            }
            // 区分失败原因，输出可操作诊断：节点未注册（含能力缺失/已下线）vs 节点存在但不健康
            if (node == null) {
                log.warn("RPC 定向调用无可用节点（目录中不存在）: interface={}, 目标={}, "
                                + "当前接口目录节点={}, 物理节点地址池={}, 不健康节点={}; "
                                + "请确认目标服务已启动并注册到 etcd、且其 transport.conf providers 声明了该接口",
                        interfaceName, key, snapshot.byKey().keySet(), addressPool.keySet(),
                        healthChecker.getUnhealthyNodes());
            } else {
                log.warn("RPC 定向调用节点不健康: interface={}, 目标={}, 健康状态={}; "
                                + "该节点可能因连续调用失败被健康检查摘除，将按半开窗口自动恢复",
                        interfaceName, key, healthChecker.getState(key));
            }
            return null;
        }

        Set<NodeKey> excluded = excludedNodes == null ? Set.of() : excludedNodes;
        List<RouteNode> base = snapshot.candidates(group, route.version(), route.tags());
        ArrayList<RouteNode> candidates = new ArrayList<>(base.size());
        for (RouteNode node : base) {
            if (!excluded.contains(node.nodeKey()) && healthChecker.isAvailable(node.nodeKey())) {
                candidates.add(node);
            }
        }
        MetricsManager.record("rpc.route.candidates", base.size(),
                "interface", interfaceName, "mode", route.mode().name());
        MetricsManager.record("rpc.route.healthy", candidates.size(),
                "interface", interfaceName, "mode", route.mode().name());
        AffinityKey affinity = route.affinity();
        while (!candidates.isEmpty()) {
            RouteNode node = binding.loadBalancer().select(candidates, affinity);
            if (node == null) {
                return null;
            }
            if (healthChecker.tryAcquire(node.nodeKey())) {
                MetricsManager.increment("rpc.route.selected", "interface", interfaceName,
                        "mode", route.mode().name(), "loadBalance", binding.loadBalancer().name());
                return new RouteTarget(node.nodeKey());
            }
            candidates.remove(node);
        }
        return null;
    }

    public List<RouteTarget> selectAllTargets(String interfaceName, InvocationRoute plan) {
        InvocationRoute route = Objects.requireNonNull(plan, "plan");
        ServiceBinding binding = bindingOf(interfaceName, route.serverType());
        if (binding == null) {
            return List.of();
        }
        String group = route.group() == null || route.group().isBlank()
                ? binding.defaultSelector().group().value() : route.group();
        EndpointSnapshot snap = binding.directory().snapshot();
        List<RouteNode> candidates = snap.candidates(group, route.version(), route.tags());
        List<RouteTarget> result = candidates.stream()
                .filter(node -> healthChecker.isAvailable(node.nodeKey()))
                .filter(node -> healthChecker.tryAcquire(node.nodeKey()))
                .map(node -> new RouteTarget(node.nodeKey()))
                .toList();
        if (result.isEmpty()) {
            log.warn("selectAllTargets 结果为空: interface={}, serverType={}, group={}, "
                    + "目录总节点={}, 该group候选={}, 不健康节点={}",
                    interfaceName, route.serverType(), group,
                    snap.byKey().size(), candidates.size(),
                    healthChecker.getUnhealthyNodes());
        }
        return result;
    }

    public LoadBalancer getLoadBalancer(String interfaceName, ServerType serverType) {
        ServiceBinding binding = bindingOf(interfaceName, serverType);
        return binding == null ? null : binding.loadBalancer();
    }

    private ServiceBinding bindingOf(String interfaceName, ServerType serverType) {
        ServerType resolvedType = resolveServerType(interfaceName, serverType);
        ServiceBinding binding = resolvedType == null ? null
                : bindings.get(new BindingKey(interfaceName, resolvedType));
        if (binding == null) {
            log.error("接口未注册该 serverType: {}@{}", interfaceName, resolvedType);
        }
        return binding;
    }

    /**
     * 当前治理配置全局版本（doc/refactor/55 §5.1）。
     * <p>
     * 热路径（{@link org.playmore.common.transport.grpc.proxy.RpcMethodHandle#governance}）只读本值与句柄快照比对；
     * 版本一致即直接复用快照，不查任何治理配置 Map。
     */
    public long currentConfigVersion() {
        return configVersion.get();
    }

    /**
     * 接口配置修订号（doc/refactor/55 §5.3）：该接口配置每次发布（静态注册 / etcd 变更）+1。
     */
    public long interfaceConfigRevision(String interfaceName) {
        Long revision = interfaceConfigRevisions.get(interfaceName);
        return revision == null ? 0L : revision;
    }

    /**
     * 一次性解析方法级全部治理参数（doc/refactor/55 §6）。
     * <p>
     * 优先级与逐项 getter 完全一致（动态方法级 &gt; 动态接口级 &gt; 静态方法级 &gt;
     * 静态接口级 &gt; 全局默认），但整个解析只读一次动态配置、一次接口静态配置、
     * 一次方法级 Map —— 由 {@link org.playmore.common.transport.grpc.proxy.RpcMethodHandle} 慢路径（首次调用 / 版本变更）调用并缓存，
     * 稳态热路径不再触达本方法。下方逐项 getter 保留为非热路径诊断 API，
     * {@code RpcHotPathArchTest} 禁止调用方 / 生成代理回流。
     */
    public MethodGovernance resolveGovernance(String interfaceName, String methodName) {
        return resolveGovernance(getDynamicConfig(interfaceName),
                interfaceConfigs.get(interfaceName), methodName);
    }

    /**
     * 纯函数形态的治理解析（静态可见，供 characterization 测试直接构造入参，
     * 无需实例化 router）。
     * <p>
     * <b>per-cmdId 治理键</b>：通用归并通道下 gRPC 方法名全部收敛为 {@code Call}/{@code Cast}，
     * 生成门面（如 {@code ChatRpcClient}）以 {@code call:<CMD 常量名>} 作为治理键
     * （如 {@code call:CHAT_PUBLISH_RQ}）——配置里按协议逐条覆盖 timeout/retries；
     * 协议级键未配置时回落到基础方法名（{@code call}）的接口级配置。
     */
    static MethodGovernance resolveGovernance(ConfigOverride dynamic, ConsumerEntry config,
                                              String methodName) {
        MethodConfig dynMethod = lookupMethod(dynamic == null ? null : dynamic.methods(), methodName);
        MethodConfig staticMethod = lookupMethod(config == null ? null : config.methods(), methodName);
        return new MethodGovernance(
                resolveCluster(dynMethod, dynamic, staticMethod, config),
                resolveTimeout(dynMethod, dynamic, staticMethod, config),
                resolveRetries(dynMethod, dynamic, staticMethod, config),
                resolveIdempotent(dynMethod, staticMethod, config),
                config != null ? config.failbackRetryInterval() : DEFAULT_FAILBACK_RETRY_INTERVAL_MILLIS,
                config != null ? config.failbackMaxRetries() : DEFAULT_FAILBACK_MAX_RETRIES);
    }

    /**
     * 方法级配置查找（带 per-cmdId 回落）：{@code call:CHAT_PUBLISH_RQ} 未配置时
     * 回落基础方法名 {@code call}，保证归并通道只需配一份接口级默认值。
     */
    private static MethodConfig lookupMethod(Map<String, MethodConfig> methods, String methodName) {
        if (methods == null) {
            return null;
        }
        MethodConfig cfg = methods.get(methodName);
        if (cfg != null) {
            return cfg;
        }
        int colon = methodName.indexOf(':');
        return colon > 0 ? methods.get(methodName.substring(0, colon)) : null;
    }

    private static final long DEFAULT_FAILBACK_RETRY_INTERVAL_MILLIS = 5000L;
    private static final int DEFAULT_FAILBACK_MAX_RETRIES = 3;

    private static ClusterStrategy resolveCluster(MethodConfig dynMethod, ConfigOverride dynamic,
                                                  MethodConfig staticMethod, ConsumerEntry config) {
        if (dynMethod != null && dynMethod.cluster() != null) {
            return dynMethod.cluster();
        }
        if (dynamic != null && dynamic.cluster() != null) {
            return dynamic.cluster();
        }
        if (staticMethod != null && staticMethod.cluster() != null) {
            return staticMethod.cluster();
        }
        if (config != null && config.cluster() != null) {
            return config.cluster();
        }
        return ClusterStrategy.FAILFAST;
    }

    private static long resolveTimeout(MethodConfig dynMethod, ConfigOverride dynamic,
                                       MethodConfig staticMethod, ConsumerEntry config) {
        if (dynMethod != null && dynMethod.timeout() != null) {
            return dynMethod.timeout();
        }
        if (dynamic != null && dynamic.timeout() != null) {
            return dynamic.timeout();
        }
        if (staticMethod != null && staticMethod.timeout() != null) {
            return staticMethod.timeout();
        }
        return config != null ? config.timeout() : 0L;
    }

    private static int resolveRetries(MethodConfig dynMethod, ConfigOverride dynamic,
                                      MethodConfig staticMethod, ConsumerEntry config) {
        if (dynMethod != null && dynMethod.retries() != null) {
            return dynMethod.retries();
        }
        if (dynamic != null && dynamic.retries() != null) {
            return dynamic.retries();
        }
        if (staticMethod != null && staticMethod.retries() != null) {
            return staticMethod.retries();
        }
        return config != null ? config.retries() : 2;
    }

    private static boolean resolveIdempotent(MethodConfig dynMethod, MethodConfig staticMethod,
                                             ConsumerEntry config) {
        if (dynMethod != null && dynMethod.idempotent() != null) {
            return dynMethod.idempotent();
        }
        if (staticMethod != null && staticMethod.idempotent() != null) {
            return staticMethod.idempotent();
        }
        return config != null && config.idempotent();
    }

    /**
     * 接口配置发布（doc/refactor/55 §5.1）：先更新接口修订，再 bump 全局版本。
     * 由 etcd 回调与静态注册路径调用，调用前提是配置 Map 已完成变更。
     * 包内可见以便同包测试直接触发接口修订变更。
     */
    void publishInterfaceConfigChange(String interfaceName) {
        interfaceConfigRevisions.merge(interfaceName, 1L, Long::sum);
        configVersion.incrementAndGet();
    }

    /**
     * 获取接口的治理配置
     */
    public ConsumerEntry getInterfaceConfig(String interfaceName) {
        return interfaceConfigs.get(interfaceName);
    }

    /**
     * 获取接口级集群容错策略（不考虑方法级覆盖）
     * <p>
     * 优先级：etcd 动态配置 > application.conf 静态配置 > FAILFAST
     */
    public ClusterStrategy getClusterStrategy(String interfaceName) {
        // 优先查动态配置
        ConfigOverride dynamic = getDynamicConfig(interfaceName);
        if (dynamic != null && dynamic.cluster() != null) {
            return dynamic.cluster();
        }
        ConsumerEntry config = interfaceConfigs.get(interfaceName);
        return config != null ? config.cluster() : ClusterStrategy.FAILFAST;
    }

    /**
     * 获取方法级集群容错策略（方法级 → 接口级 → FAILFAST）
     * <p>
     * 优先级：etcd 动态方法级 > etcd 动态接口级 > 静态方法级 > 静态接口级 > FAILFAST
     *
     * @param interfaceName 接口名
     * @param methodName    方法名
     */
    public ClusterStrategy getClusterStrategy(String interfaceName, String methodName) {
        // 优先查动态配置
        ConfigOverride dynamic = getDynamicConfig(interfaceName);
        if (dynamic != null) {
            // 动态方法级
            if (dynamic.methods() != null) {
                var mc = dynamic.methods().get(methodName);
                if (mc != null && mc.cluster() != null) {
                    return mc.cluster();
                }
            }
            // 动态接口级
            if (dynamic.cluster() != null) {
                return dynamic.cluster();
            }
        }
        ConsumerEntry config = interfaceConfigs.get(interfaceName);
        return config != null ? config.resolveCluster(methodName) : ClusterStrategy.FAILFAST;
    }

    /**
     * 获取接口级超时配置（毫秒，不考虑方法级覆盖）
     * <p>
     * 优先级：etcd 动态配置 > application.conf 静态配置 > 0
     */
    public long getTimeout(String interfaceName) {
        ConfigOverride dynamic = getDynamicConfig(interfaceName);
        if (dynamic != null && dynamic.timeout() != null) {
            return dynamic.timeout();
        }
        ConsumerEntry config = interfaceConfigs.get(interfaceName);
        return config != null ? config.timeout() : 0;
    }

    /**
     * 获取方法级超时配置（方法级 → 接口级 → 0）
     * <p>
     * 优先级：etcd 动态方法级 > etcd 动态接口级 > 静态方法级 > 静态接口级 > 0
     *
     * @param interfaceName 接口名
     * @param methodName    方法名
     */
    public long getTimeout(String interfaceName, String methodName) {
        ConfigOverride dynamic = getDynamicConfig(interfaceName);
        if (dynamic != null) {
            if (dynamic.methods() != null) {
                var mc = dynamic.methods().get(methodName);
                if (mc != null && mc.timeout() != null) {
                    return mc.timeout();
                }
            }
            if (dynamic.timeout() != null) {
                return dynamic.timeout();
            }
        }
        ConsumerEntry config = interfaceConfigs.get(interfaceName);
        return config != null ? config.resolveTimeout(methodName) : 0;
    }

    /**
     * 获取接口级重试次数（不考虑方法级覆盖）
     * <p>
     * 优先级：etcd 动态配置 > application.conf 静态配置 > 2
     */
    public int getRetries(String interfaceName) {
        ConfigOverride dynamic = getDynamicConfig(interfaceName);
        if (dynamic != null && dynamic.retries() != null) {
            return dynamic.retries();
        }
        ConsumerEntry config = interfaceConfigs.get(interfaceName);
        return config != null ? config.retries() : 2;
    }

    /**
     * 获取方法级重试次数（方法级 → 接口级 → 2）
     * <p>
     * 优先级：etcd 动态方法级 > etcd 动态接口级 > 静态方法级 > 静态接口级 > 2
     *
     * @param interfaceName 接口名
     * @param methodName    方法名
     */
    public int getRetries(String interfaceName, String methodName) {
        ConfigOverride dynamic = getDynamicConfig(interfaceName);
        if (dynamic != null) {
            if (dynamic.methods() != null) {
                var mc = dynamic.methods().get(methodName);
                if (mc != null && mc.retries() != null) {
                    return mc.retries();
                }
            }
            if (dynamic.retries() != null) {
                return dynamic.retries();
            }
        }
        ConsumerEntry config = interfaceConfigs.get(interfaceName);
        return config != null ? config.resolveRetries(methodName) : 2;
    }

    /**
     * 按节点解析 SocketAddress（供 Vert.x 原生 Client 代理路径按节点寻址）
     *
     * @return 节点地址；节点已下线时返回 null
     */
    public SocketAddress addressOf(NodeKey nodeKey) {
        return addressPool.get(nodeKey);
    }

    public boolean isIdempotent(String interfaceName, String methodName) {
        ConfigOverride dynamic = getDynamicConfig(interfaceName);
        if (dynamic != null && dynamic.methods() != null) {
            var method = dynamic.methods().get(methodName);
            if (method != null && method.idempotent() != null) {
                return method.idempotent();
            }
        }
        ConsumerEntry config = interfaceConfigs.get(interfaceName);
        return config != null && config.resolveIdempotent(methodName);
    }

    public long getFailbackRetryInterval(String interfaceName) {
        ConsumerEntry config = interfaceConfigs.get(interfaceName);
        return config != null ? config.failbackRetryInterval() : 5000;
    }

    public int getFailbackMaxRetries(String interfaceName) {
        ConsumerEntry config = interfaceConfigs.get(interfaceName);
        return config != null ? config.failbackMaxRetries() : 3;
    }

    /**
     * 关闭配置热更新监听器（须在 {@link EtcdServiceRegistry#close()} 之前调用）
     * <p>
     * ConfigWatcher 复用注册中心的 etcd client。若先关闭 etcd client，
     * Watch 流会触发 onCompleted 并调度重连，重连时 client 已终止，
     * 产生无谓的 RejectedExecutionException ERROR 日志。先关闭可避免该竞态。
     * 本方法幂等，可安全重复调用。
     */
    public void closeConfigWatcher() {
        if (configWatcher != null) {
            configWatcher.close();
        }
    }

    /**
     * 关闭路由器（含优雅停服等待）
     */
    public void shutdown() {
        // Step 1: 优雅等待 in-flight 请求完成
        if (shutdownWaitSeconds > 0) {
            log.info("ServiceRouter 优雅停服: 等待 {} 秒, 让 in-flight 请求完成...", shutdownWaitSeconds);
            try {
                Thread.sleep(shutdownWaitSeconds * 1000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // Step 2: 关闭配置热更新监听器（幂等，可能已在 shutdown 前被关闭）
        closeConfigWatcher();

        // Step 3: 关闭健康检查器
        healthChecker.shutdown();

        // Step 4: 清理绑定、目录和负载均衡器
        for (ServiceBinding binding : bindings.values()) {
            binding.directory().clear();
            binding.loadBalancer().close();
        }
        bindings.clear();
        bindingsByType.clear();
        interfaceToServerTypes.clear();
        interfaceConfigs.clear();
        addressPool.clear();
        // 停服也是一次配置发布（doc/55 §5.1）：清修订并 bump 全局版本，
        // 让残留句柄快照重新校验后回退默认值
        interfaceConfigRevisions.clear();
        configVersion.incrementAndGet();
    }

    // ======================== 内部方法 ========================

    static boolean supports(ServiceInstance instance, String interfaceName) {
        return "true".equals(instance.getMetadataView().get(
                ServiceMetadataKeys.capability(interfaceName)));
    }

    private final Set<ServerType> watchedServerTypes = ConcurrentHashMap.newKeySet();

    private void watchServerType(ServerType serverType) {
        if (!watchedServerTypes.add(serverType)) {
            return;
        }
        String typeName = ServerTypes.toEtcdName(serverType);
        registry.watch(typeName, new EtcdServiceRegistry.NodeChangeListener() {
            @Override
            public void onNodeAdded(ServiceInstance instance) {
                NodeKey nodeKey = NodeKey.from(instance);
                SocketAddress address = SocketAddress.inetSocketAddress(instance.getPort(), instance.getHost());
                addressPool.put(nodeKey, address);
                List<ServiceBinding> affected = bindingsByType.getOrDefault(serverType,
                        new CopyOnWriteArrayList<>());
                for (ServiceBinding binding : affected) {
                    applyInstanceToBinding(instance, binding);
                }
                log.info("ServiceRouter 节点上线: nodeKey={}, bindings={}", nodeKey, affected.size());
            }

            @Override
            public void onNodeRemoved(NodeKey nodeKey) {
                addressPool.remove(nodeKey);
                healthChecker.removeNode(nodeKey);
                List<ServiceBinding> affected = bindingsByType.getOrDefault(serverType,
                        new CopyOnWriteArrayList<>());
                for (ServiceBinding binding : affected) {
                    binding.publish(binding.directory().remove(nodeKey));
                }
                log.info("ServiceRouter 节点下线: nodeKey={}, bindings={}", nodeKey, affected.size());
            }
        });
        log.info("ServiceRouter 开始 Watch: serverType={}", typeName);
    }

    /**
     * 将节点实例应用到单个接口绑定：能力校验 + 共享 Channel 获取 + 目录 upsert + 发布快照。
     * <p>
     * 供 Watch 节点上线回调与 {@link #backfillBinding(ServiceBinding, ServerType)}
     * 初始回填共用，保证两条路径行为一致。upsert 幂等，并发调用安全。
     */
    private void applyInstanceToBinding(ServiceInstance instance, ServiceBinding binding) {
        NodeKey nodeKey = NodeKey.from(instance);
        String interfaceName = binding.key().interfaceName();
        if (!supports(instance, interfaceName)) {
            log.warn("Provider 未暴露目标接口，忽略节点: nodeKey={}, interface={}, "
                            + "metadata={}",
                    nodeKey, interfaceName, instance.getMetadataView());
            return;
        }
        EndpointSnapshot snapshot = binding.directory().upsert(
                new RouteNode(nodeKey, instance.getMetadataView()));
        binding.publish(snapshot);
    }

    /**
     * 获取接口的动态配置覆盖（从 etcd 热更新）
     *
     * @param interfaceName 接口名
     * @return 动态配置，null 表示无动态配置
     */
    private ConfigOverride getDynamicConfig(String interfaceName) {
        return configWatcher != null ? configWatcher.getDynamicConfig(interfaceName) : null;
    }
}
