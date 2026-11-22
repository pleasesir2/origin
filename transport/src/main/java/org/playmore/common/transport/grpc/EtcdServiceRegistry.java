package org.playmore.common.transport.grpc;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.lease.LeaseKeepAliveResponse;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.PutOption;
import io.etcd.jetcd.options.WatchOption;
import io.etcd.jetcd.support.CloseableClient;
import io.etcd.jetcd.watch.WatchEvent;
import io.etcd.jetcd.watch.WatchResponse;
import io.grpc.stub.StreamObserver;
import lombok.Getter;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.EtcdMetric;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.discovery.ServerTypes;
import org.playmore.common.transport.discovery.ServiceInstance;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * etcd 服务注册与发现组件
 * <p>
 * 职责单一：只负责 etcd 交互（注册/注销/Watch），不涉及 gRPC 连接管理。
 * <p>
 * 核心机制：
 * <ul>
 *   <li>注册：创建 Lease（TTL 10秒），写入节点信息，启动 KeepAlive 自动续约</li>
 *   <li>注销：Revoke Lease → Key 自动删除</li>
 *   <li>Watch：基于 gRPC 长连接监听前缀变更，毫秒级感知节点上下线</li>
 *   <li>容灾：节点宕机 → KeepAlive 停止 → Lease 过期 → Key 自动删除 → Watch 通知</li>
 *   <li><b>Group 分组</b>：etcd Key 包含 group 维度，前缀 Watch 天然按 group 过滤（对标 Dubbo group）</li>
 * </ul>
 * <p>
 * etcd Key 格式：{@code /namespace/services/{serverType}/{group}/{serverId}}
 *
 * @author zhangpeng
 */
public class EtcdServiceRegistry {

    /**
     * 注册中心专用日志通道（category 固定为 {@code etcd.registry}，不用类名）。
     * <p>
     * 各模块 {@code log4j2.xml} 经 {@code <AsyncLogger name="etcd.registry" additivity="false">}
     * 把本类全部日志（注册 / KeepAlive 自愈 / Watch 重连 / 全量对账 / 节点上下线，
     * 含周期对账的 INFO 刷屏）路由到独立的 {@code etcd-registry.log}，
     * 不再进入 {@code common.log} 污染业务日志；ERROR 仍双写 {@code error.log} 保留统一告警入口。
     */
    private static final Logger log = LogManager.getLogger("etcd.registry");


    /**
     * -- GETTER --
     * 获取 etcd 客户端（供配置热更新等组件复用）
     */
    @Getter
    private final Client etcdClient;
    /**
     * -- GETTER --
     * 获取命名空间
     */
    @Getter
    private final String namespace;
    private final long leaseTtlSeconds;

    /**
     * 当前 lease id。
     * volatile：由注册自愈的虚拟线程写入，被 {@link #close()} 与日志读取。
     */
    private volatile long leaseId = -1;
    /**
     * 当前 KeepAlive 客户端。
     * volatile：注册自愈会替换它，读写跨线程。
     */
    private volatile CloseableClient keepAliveClient;
    private final ConcurrentHashMap<String, Watch.Watcher> watchers = new ConcurrentHashMap<>();

    /**
     * 是否已关闭（防止关闭后仍触发重连）
     */
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * 各 watchKey 最近一次「全量对账完成」日志的对账签名
     * （{@code etcd节点数/剔除数/本地节点数}），用于状态变化检测。
     */
    private final ConcurrentHashMap<String, String> lastReconcileSignature = new ConcurrentHashMap<>();

    /**
     * 各 watchKey 最近一次「全量对账完成」日志的时间戳（仅真正打日志时更新）。
     */
    private final ConcurrentHashMap<String, Long> lastReconcileLogTime = new ConcurrentHashMap<>();

    /**
     * 连续失败多少次后开始打告警日志 / 计 persistent_failure 指标。
     * <p>
     * 注意：<b>重试本身无上限</b>。历史实现在 10 次后彻底放弃，导致 etcd 长时间抖动
     * （或调试断点长时间挂起）之后节点永久失联、只能重启进程 —— 生产环境下"放弃"
     * 没有任何价值，故改为无限退避重试，仅用本阈值控制告警噪音。
     */
    private static final int FAILURE_ALERT_THRESHOLD = 5;

    /**
     * 越过告警阈值后的日志降频间隔（每 N 次失败打一条 ERROR，避免刷屏）。
     * 退避封顶 30s，故 12 次约等于 6 分钟一条。
     */
    private static final int FAILURE_LOG_THROTTLE = 12;

    /**
     * 周期对账「完成」日志的心跳间隔：对账签名（节点数/剔除数）未变化时，
     * 最多每隔该间隔打一条，证明对账循环仍在运行；状态变化则立即打。
     * 避免稳定态下每轮（{@code max(leaseTtl/2, 2s)}）都刷屏。
     */
    private static final long RECONCILE_HEARTBEAT_LOG_MILLIS = 5 * 60 * 1000L;

    /**
     * 当前节点自身实例（首次 {@link #register} 后保存，供注册自愈使用）。
     * volatile：自愈线程与 register 线程可能不同。
     */
    private volatile ServiceInstance selfInstance;

    /**
     * KeepAlive 代际号：每次 {@link #doRegister} 建立新 KeepAlive 前自增。
     * <p>
     * 观察者回调只在自己的代际仍是当前代际时才触发自愈，用来杜绝：
     * ① 旧 KeepAlive 的迟到回调（close 或 jetcd 版本差异导致的 onCompleted/onError）
     * 唤起第二条自愈链；② 多条并发自愈链各自 grant lease，把 {@link #leaseId}
     * 写成非当前值，导致停服 revoke 错 lease、节点在 etcd 残留至 TTL。
     */
    private final AtomicLong keepAliveEpoch = new AtomicLong();

    /**
     * 已登记的 Watch 任务：watchKey → 任务描述。
     * <p>
     * 供周期对账循环复用：对账需要重新执行「全量拉取 + 差集回调」，
     * 因此必须记住每个 Watch 的前缀范围与监听器。
     */
    private final ConcurrentHashMap<String, WatchTask> watchTasks = new ConcurrentHashMap<>();

    /**
     * 对账循环是否已启动（只启动一次）。
     */
    private final AtomicBoolean reconcileStarted = new AtomicBoolean(false);

    /**
     * 节点缓存：serverType → (NodeKey → ServiceInstance)。
     */
    private final ConcurrentHashMap<String, ConcurrentHashMap<NodeKey, ServiceInstance>> instanceCache = new ConcurrentHashMap<>();

    /**
     * 一条 Watch 的代际与重连单飞。
     * <p>
     * {@code onNext} 不读本对象。断流回调只做一次代际读取和一次 CAS。
     * 每条 {@link WatchTask} 独占一份，不同 serverType / group 互不共享。
     * <p>
     * 替换顺序不可打乱：{@link #replace()} → 关闭旧 Watcher → {@link #disarm()} → 建立新 Watch。
     * 代际先推进，{@code close()} 同步回调的旧 {@code onCompleted} 进不了下一条链；
     * 单飞先解除，新流若在 {@code watch()} 返回前结束仍能再次武装。
     * 用布尔量包住 {@code close()} 挡不住迟到回调（与 KeepAlive 代际同一类 jetcd 行为）。
     */
    static final class WatchGeneration {
        private final AtomicLong epoch = new AtomicLong();
        private final AtomicBoolean reconnecting = new AtomicBoolean();

        long current() {
            return epoch.get();
        }

        boolean isCurrent(long observed) {
            return epoch.get() == observed;
        }

        /** 抢占重连链。已有链在飞时返回 false。 */
        boolean tryArm() {
            return reconnecting.compareAndSet(false, true);
        }

        /**
         * 断流是否应启动重连。先看代际再 CAS：旧代际不会抢走当前链。
         */
        boolean acceptTerminal(long observed) {
            return isCurrent(observed) && tryArm();
        }

        /** @return 新监听器必须捕获的代际 */
        long replace() {
            return epoch.incrementAndGet();
        }

        void disarm() {
            reconnecting.set(false);
        }
    }

    /**
     * Watch 任务描述（对账循环与重连复用）。
     * <p>
     * 代际挂在任务上，而不是注册中心的全局计数：Watch 是多条流，KeepAlive 才是单流。
     */
    private static final class WatchTask {
        private final String serverType;
        private final String group;
        private final NodeChangeListener listener;
        private final WatchGeneration generation = new WatchGeneration();

        private WatchTask(String serverType, String group, NodeChangeListener listener) {
            this.serverType = serverType;
            this.group = group;
            this.listener = listener;
        }

        private String serverType() {
            return serverType;
        }

        private String group() {
            return group;
        }

        private NodeChangeListener listener() {
            return listener;
        }

        private WatchGeneration generation() {
            return generation;
        }

        /** etcd 前缀：group 为 null 时监听整个 serverType */
        private String prefix(String namespace) {
            return namespace + "/services/" + serverType + "/" + (group != null ? group + "/" : "");
        }

        /** watchers / watchTasks 的 key */
        private String watchKey() {
            return group != null ? serverType + "/" + group : serverType;
        }
    }

    public EtcdServiceRegistry(String[] endpoints, String namespace, long leaseTtlSeconds) {
        this.namespace = withEnvIsolation(namespace);
        this.leaseTtlSeconds = leaseTtlSeconds;
        this.etcdClient = Client.builder().endpoints(endpoints).build();
        log.info("etcd ServiceRegistry 初始化, endpoints={}, namespace={}, leaseTtl={}s", String.join(",", endpoints), this.namespace, leaseTtlSeconds);
    }

    /**
     * 环境隔离（P4）：release / pre-release 档位在 namespace 后追加环境后缀
     * （如 {@code /playmore → /playmore/release}），防止测试与生产共用 etcd 集群时
     * 服务发现互相串台。dev / test 档保持原 namespace（兼容既有部署拓扑）。
     * <p>注册 key 与 Watch 前缀均使用 {@link #namespace}，隔离对两侧一致生效。
     * 幂等：已是环境后缀结尾的 namespace 原样返回（配置侧显式指定时不重复追加）。</p>
     */
    private static String withEnvIsolation(String namespace) {
        try {
            if (!org.playmore.common.config.EnvironmentGuard.needsEtcdIsolation()) {
                return namespace;
            }
            String env = org.playmore.common.config.EnvironmentGuard.currentEnvironment();
            String suffix = "/" + env;
            if (namespace == null || namespace.isBlank()) {
                return suffix;
            }
            return namespace.endsWith(suffix) ? namespace : namespace + suffix;
        } catch (Throwable t) {
            // 配置未加载等异常：退回原 namespace（不阻断启动）
            return namespace;
        }
    }

    /**
     * 注册当前节点到 etcd。
     * <p>
     * 创建 Lease（绑定 TTL）→ 写入节点信息 → 启动 KeepAlive 自动续约 → 启动周期对账循环。
     * 首次注册后保存 {@link #selfInstance}，以便 KeepAlive 断开时由
     * {@link #scheduleReRegister(int)} 重新注册（注册自愈）。
     */
    public void register(ServiceInstance instance) throws Exception {
        instance.validateAndNormalize();
        this.selfInstance = instance;
        doRegister(instance);
        log.info("etcd 服务注册成功: {}, leaseId={}", instance, leaseId);
        startReconcileLoop();
    }

    /**
     * 执行实际的 Lease grant + KV put + KeepAlive 启动。
     * <p>
     * 抽取自 {@link #register}，供注册自愈复用：自愈时无需重复 validateAndNormalize，
     * 直接对保存的 {@link #selfInstance} 重新走一遍 etcd 写入即可。
     * <p>
     * 关键时序（顺序不可调换）：
     * <ol>
     *   <li>递增 {@link #keepAliveEpoch} 并关闭旧 KeepAlive —— 旧观察者的迟到回调自此失效，
     *       杜绝并发自愈链</li>
     *   <li>grant 新 lease → put key（etcd 会把 key 从旧 lease 上 detach 并 attach 到新 lease）</li>
     *   <li>put <b>成功后</b>才更新 {@link #leaseId}，并回收旧 lease —— 此时旧 lease 已无挂载 key，
     *       revoke 不会误删节点；put 失败则保留旧 lease（节点信息尚在 etcd，比直接失联更安全）</li>
     * </ol>
     * synchronized：保证 grant → put → keepAlive 三步对同一实例串行，不与并发自愈交错。
     */
    private synchronized void doRegister(ServiceInstance instance) throws Exception {
        if (closed.get()) {
            throw new IllegalStateException("etcd Registry 已关闭, 拒绝注册");
        }
        long previousLeaseId = this.leaseId;

        // Step 1: 旧 KeepAlive 失效（epoch 递增后其回调不再触发自愈）
        long epoch = keepAliveEpoch.incrementAndGet();
        CloseableClient oldKeepAlive = this.keepAliveClient;
        if (oldKeepAlive != null) {
            this.keepAliveClient = null;
            try {
                oldKeepAlive.close();
            } catch (Exception ignored) {
            }
        }

        // Step 2: 创建 Lease
        var leaseResponse = etcdClient.getLeaseClient()
                .grant(leaseTtlSeconds).get(5, TimeUnit.SECONDS);
        long newLeaseId = leaseResponse.getID();

        // Step 3: 写入节点信息（绑定新 Lease）
        String key = instance.toEtcdKey(namespace);
        String value = instance.toJson();
        etcdClient.getKVClient().put(
                ByteSequence.from(key, StandardCharsets.UTF_8),
                ByteSequence.from(value, StandardCharsets.UTF_8),
                PutOption.builder().withLeaseId(newLeaseId).build()
        ).get(5, TimeUnit.SECONDS);
        this.leaseId = newLeaseId;

        // Step 4: 启动 KeepAlive —— 断开时触发注册自愈（仅当代际仍有效）
        this.keepAliveClient = etcdClient.getLeaseClient().keepAlive(newLeaseId,
                new StreamObserver<>() {
                    @Override
                    public void onNext(LeaseKeepAliveResponse response) {
                    }

                    @Override
                    public void onError(Throwable t) {
                        if (isStaleEpoch(epoch)) {
                            log.debug("etcd KeepAlive 异常来自已失效代际, 忽略, leaseId={}", newLeaseId);
                            return;
                        }
                        log.error("etcd KeepAlive 异常, leaseId={}, 触发注册自愈, e: ", newLeaseId, t);
                        scheduleReRegister(1);
                    }

                    @Override
                    public void onCompleted() {
                        if (isStaleEpoch(epoch)) {
                            return;
                        }
                        log.warn("etcd KeepAlive 流结束（lease 可能已失效）, leaseId={}, 触发注册自愈", newLeaseId);
                        scheduleReRegister(1);
                    }
                });

        // Step 5: 回收旧 lease（key 已改挂新 lease，此处 revoke 不会删节点）
        if (previousLeaseId >= 0 && previousLeaseId != newLeaseId) {
            revokeQuietly(previousLeaseId);
        }
    }

    /**
     * 判断某个 KeepAlive 代际是否已失效（已被新注册替换，或 Registry 已关闭）。
     */
    private boolean isStaleEpoch(long epoch) {
        return closed.get() || keepAliveEpoch.get() != epoch;
    }

    /**
     * 尽力回收指定 lease（失败仅告警：lease 会在 TTL 到期后由 etcd 自动清理）。
     */
    private void revokeQuietly(long staleLeaseId) {
        try {
            etcdClient.getLeaseClient().revoke(staleLeaseId).get(5, TimeUnit.SECONDS);
            log.info("etcd 旧 lease 已回收, staleLeaseId={}", staleLeaseId);
        } catch (Exception e) {
            log.warn("etcd 旧 lease 回收失败（将在 TTL={}s 后自动过期）, staleLeaseId={}, e: {}",
                    leaseTtlSeconds, staleLeaseId, e.toString());
        }
    }

    /**
     * Watch 指定 serverType + group 的节点变更（对标 Dubbo group 过滤）
     * <p>
     * 先拉全量，再 Watch 增量。每次节点上下线都会回调 listener。
     * <p>
     * etcd 前缀 Watch 天然支持 group 过滤：
     * <ul>
     *   <li>Watch {@code /playmore/services/game/default/} → 只感知 default 分组的 game 节点</li>
     *   <li>Watch {@code /playmore/services/game/gray/} → 只感知 gray 分组的 game 节点</li>
     * </ul>
     *
     * @param serverType 要监听的服务类型（如 "game"、"gateway"）
     * @param group      服务分组（如 "default"、"gray"），null 或空串视为 "default"
     * @param listener   节点变更回调
     */
    public void watch(String serverType, String group, NodeChangeListener listener) {
        String resolvedGroup = (group == null || group.isBlank())
                ? ServiceInstance.DEFAULT_GROUP : group;
        startWatch(new WatchTask(serverType, resolvedGroup, listener));
    }

    /**
     * Watch 整个 serverType（所有 group）的节点变更
     * <p>
     * 监听前缀 {@code /namespace/services/{serverType}/}，节点分组从回调
     * {@link ServiceInstance#getGroup()}（节点 JSON 的 group 字段）获得。
     * 供 ServiceRouter 类型级 Watch 使用：节点表按 group 分桶，选择时按 group 过滤。
     *
     * @param serverType 要监听的服务类型（如 "game"、"gateway"）
     * @param listener   节点变更回调
     */
    public void watch(String serverType, NodeChangeListener listener) {
        startWatch(new WatchTask(serverType, null, listener));
    }

    /**
     * 启动（或重启）一个 Watch 任务：登记任务 → 尝试建立 → 失败则转入退避重连。
     * <p>
     * <b>启动期 etcd 不可用不会让进程启动失败</b>：首次建立失败同样进入退避重试，
     * 直到成功为止。
     */
    private void startWatch(WatchTask task) {
        watchTasks.put(task.watchKey(), task);
        if (!tryWatch(task)) {
            scheduleWatchReconnect(task, 1);
        }
    }

    /**
     * 尝试建立一次 Watch：先「全量拉取 + 对账」，成功后再挂增量 Watcher。
     * <p>
     * <b>关键约束（历史缺陷修复）</b>：全量拉取失败时<b>绝不建立 Watcher</b>。
     * 老实现把全量拉取异常吞掉后仍然挂 Watcher 并打印"重连成功"，一旦重连瞬间
     * etcd 客户端尚未恢复（get 超时），就会进入「目录为空 + Watcher 健康」的稳定
     * 错误态：此后只吃增量事件，而对端不重启就永远不再发 PUT，导致本进程眼中
     * 对端目录永久为空、只能重启自己。
     *
     * @return true 表示全量拉取与 Watcher 建立均成功
     */
    private boolean tryWatch(WatchTask task) {
        String prefix = task.prefix(namespace);
        String watchKey = task.watchKey();
        ByteSequence prefixKey = ByteSequence.from(prefix, StandardCharsets.UTF_8);

        // Step 1: 全量拉取 + 对账（失败即放弃本次建立，由调用方退避重试）
        try {
            syncFull(task, prefixKey);
        } catch (Exception e) {
            log.error("etcd 全量拉取失败, 本次不建立 Watch（避免空目录稳定态）, watchKey={}, e: ",
                    watchKey, e);
            MetricsManager.increment(EtcdMetric.DIRECTORY_SYNC_FAILURE,
                    "serverType", task.serverType());
            return false;
        }

        // Step 2: Watch 增量。监听器捕获此刻的代际；此后 replace() 会使这份回调失效。
        try {
            long watchEpoch = task.generation().current();
            Watch.Watcher watcher = etcdClient.getWatchClient().watch(
                    prefixKey,
                    WatchOption.builder().isPrefix(true).build(),
                    new Watch.Listener() {
                        @Override
                        public void onNext(WatchResponse response) {
                            for (WatchEvent event : response.getEvents()) {
                                switch (event.getEventType()) {
                                    case PUT -> applyPutEvent(task, event);
                                    case DELETE -> applyDeleteEvent(task, event);
                                }
                            }
                        }

                        @Override
                        public void onError(Throwable throwable) {
                            onWatchLost(task, watchEpoch, throwable);
                        }

                        @Override
                        public void onCompleted() {
                            onWatchLost(task, watchEpoch, null);
                        }
                    }
            );
            watchers.put(watchKey, watcher);
            log.info("etcd Watch 已启动, 监听前缀: {}", prefix);
            return true;
        } catch (Exception e) {
            log.error("etcd Watch 建立失败, watchKey={}, e: ", watchKey, e);
            return false;
        }
    }

    /**
     * 全量拉取并与本地视图对账（可重入，供首次建立 / 重连 / 周期对账三处复用）。
     * <p>
     * 对账语义：
     * <ul>
     *   <li><b>存在的节点</b> → upsert 到 {@code typeCache}；<b>仅新增或元数据有变</b>时
     *       回调 {@code onNodeAdded}（变化通知语义，值语义比较 {@code equals}）——
     *       周期对账对已在线且无变化的节点静默确认，避免每轮重复「节点上线」回调
     *       造成 ServiceRouter 日志刷屏与重复绑定</li>
     *   <li><b>本地有、etcd 没有的节点</b> → 断线期间已下线的「幽灵节点」，
     *       补发 {@code onNodeRemoved}。老实现只加不删，断线期真实下线的节点会永久残留
     *       在路由目录里，请求持续打到死进程</li>
     * </ul>
     * <b>group 级 Watch 的对账范围收敛</b>：{@code typeCache} 按 serverType 存放（跨 group），
     * 而 group 级 Watch 的全量结果只覆盖本 group，故对账时必须跳过其他 group 的节点，
     * 否则会把别的 group 的健康节点误判为幽灵并删除。
     *
     * @throws Exception 拉取失败（超时 / 连接未恢复），由调用方决定退避或等下一轮
     */
    private void syncFull(WatchTask task, ByteSequence prefixKey) throws Exception {
        ConcurrentHashMap<NodeKey, ServiceInstance> typeCache = instanceCache
                .computeIfAbsent(task.serverType(), _ -> new ConcurrentHashMap<>());

        GetResponse response = etcdClient.getKVClient().get(
                prefixKey,
                GetOption.builder().isPrefix(true).build()
        ).get(5, TimeUnit.SECONDS);

        Set<NodeKey> latest = new HashSet<>();
        for (var kv : response.getKvs()) {
            String key = kv.getKey().toString(StandardCharsets.UTF_8);
            String value = kv.getValue().toString(StandardCharsets.UTF_8);
            NodeKey nodeKey = parseNodeKeyFromKey(key);
            ServiceInstance instance = ServiceInstance.fromJson(value);
            applyNodeKey(instance, nodeKey);
            instance.validateAndNormalize();
            latest.add(nodeKey);
            ServiceInstance previous = typeCache.put(nodeKey, instance);
            if (previous == null) {
                log.info("etcd 发现节点: {}", instance);
                task.listener().onNodeAdded(instance);
            } else if (!previous.equals(instance)) {
                // 元数据变更（host/port/group/metadata 漂移）：仅变化时通知。
                // 周期对账（5s 一轮）对「已在线且无变化」的节点静默确认——否则
                // ServiceRouter 每轮都打「节点上线」并重做绑定动作（日志刷屏 + 重复装配）。
                log.info("etcd 节点元数据变更: {} → {}", previous, instance);
                task.listener().onNodeAdded(instance);
            }
        }

        // 差集对账：本地有、etcd 已无 → 补发下线（group 级 Watch 只对账本 group）
        int evicted = 0;
        for (NodeKey cached : List.copyOf(typeCache.keySet())) {
            if (latest.contains(cached)) {
                continue;
            }
            if (task.group() != null && !task.group().equals(cached.group())) {
                continue;
            }
            typeCache.remove(cached);
            log.warn("etcd 对账剔除幽灵节点（本地残留但 etcd 已无）: nodeKey={}", cached);
            task.listener().onNodeRemoved(cached);
            evicted++;
        }
        if (evicted > 0) {
            MetricsManager.increment(EtcdMetric.DIRECTORY_STALE_EVICTED, evicted,
                    "serverType", task.serverType());
        }
        logReconcileSummary(task, latest.size(), evicted, typeCache.size());
        // 对账完成钩子：让监听方感知「本轮 etcd 快照结果」（如 gateway 据此做
        // game 节点连续缺失防抖）。回调运行在对账虚拟线程 / event-loop 上，
        // 实现方必须非阻塞（重活自行提交执行器）。
        task.listener().onReconcileCompleted(task.serverType(), latest.size());
    }

    /**
     * 「全量对账完成」日志限频：
     * <ul>
     *   <li>对账签名（etcd 节点数/剔除数/本地节点数）与上一次不同 → 立即打（异常实时可见）；</li>
     *   <li>签名相同且距上次日志不足 {@link #RECONCILE_HEARTBEAT_LOG_MILLIS} → 静默（稳定态不刷屏）；</li>
     *   <li>签名相同但超过心跳间隔 → 打一条，证明对账循环仍在运行。</li>
     * </ul>
     */
    private void logReconcileSummary(WatchTask task, int etcdNodeCount, int evicted, int localCount) {
        String watchKey = task.watchKey();
        String signature = etcdNodeCount + "/" + evicted + "/" + localCount;
        String prevSignature = lastReconcileSignature.put(watchKey, signature);
        Long prevLogTime = lastReconcileLogTime.get(watchKey);
        boolean signatureChanged = prevSignature == null || !prevSignature.equals(signature);
        boolean heartbeatDue = prevLogTime == null
                || System.currentTimeMillis() - prevLogTime >= RECONCILE_HEARTBEAT_LOG_MILLIS;
        if (!signatureChanged && !heartbeatDue) {
            return;
        }
        lastReconcileLogTime.put(watchKey, System.currentTimeMillis());
        log.info("etcd 全量对账完成, watchKey={}, etcd节点数={}, 剔除无效节点={}, 本地有效节点={}",
                watchKey, etcdNodeCount, evicted, localCount);
    }

    /** 处理增量 PUT 事件（节点上线 / 元数据变更） */
    private void applyPutEvent(WatchTask task, WatchEvent event) {
        ConcurrentHashMap<NodeKey, ServiceInstance> typeCache = instanceCache
                .computeIfAbsent(task.serverType(), k -> new ConcurrentHashMap<>());
        String key = event.getKeyValue().getKey().toString(StandardCharsets.UTF_8);
        String value = event.getKeyValue().getValue().toString(StandardCharsets.UTF_8);
        NodeKey nodeKey = parseNodeKeyFromKey(key);
        ServiceInstance instance = ServiceInstance.fromJson(value);
        applyNodeKey(instance, nodeKey);
        instance.validateAndNormalize();
        typeCache.put(nodeKey, instance);
        log.info("etcd 节点上线: {}", instance);
        task.listener().onNodeAdded(instance);
    }

    /** 处理增量 DELETE 事件（节点下线 / lease 过期） */
    private void applyDeleteEvent(WatchTask task, WatchEvent event) {
        ConcurrentHashMap<NodeKey, ServiceInstance> typeCache = instanceCache
                .computeIfAbsent(task.serverType(), k -> new ConcurrentHashMap<>());
        String key = event.getKeyValue().getKey().toString(StandardCharsets.UTF_8);
        NodeKey nodeKey = parseNodeKeyFromKey(key);
        ServiceInstance removed = typeCache.remove(nodeKey);
        log.info("etcd 节点下线: nodeKey={}, instance={}", nodeKey, removed);
        task.listener().onNodeRemoved(nodeKey);
    }

    /**
     * 获取指定 serverType 的已缓存节点实例快照（Watch 全量/增量累积的当前视图）
     * <p>
     * 供后注册的接口绑定做初始回填：serverType 级 Watch 只在首次建立时全量拉取，
     * 之后新注册的绑定无法再从 Watch 获得存量节点，需主动读取缓存补齐目录。
     *
     * @param serverType etcd 服务类型名（如 "game"）
     * @return 节点实例快照列表（无缓存返回空列表）
     */
    public Collection<ServiceInstance> getCachedInstances(String serverType) {
        ConcurrentHashMap<NodeKey, ServiceInstance> typeCache = instanceCache.get(serverType);
        return typeCache == null ? List.of() : List.copyOf(typeCache.values());
    }

    /**
     * 获取指定 serverType 的所有已注册 serverId
     */
    public Set<Integer> getRegisteredServerIds(String serverType) {
        ConcurrentHashMap<NodeKey, ServiceInstance> typeCache = instanceCache.get(serverType);
        if (typeCache == null) {
            return Set.of();
        }
        return typeCache.keySet().stream().map(NodeKey::serverId).collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    // ======================== Watch 自恢复 ========================

    /**
     * Watch 断流（异常或正常结束）。旧代际、已关闭、以及同一次断线上的重复回调都忽略。
     *
     * @param error 异常；流正常结束时为 null
     */
    private void onWatchLost(WatchTask task, long epoch, Throwable error) {
        if (closed.get() || !task.generation().acceptTerminal(epoch)) {
            return;
        }
        if (error != null) {
            log.error("etcd Watch 异常, watchKey={}, e: ", task.watchKey(), error);
        } else {
            log.info("etcd Watch 结束, watchKey={}", task.watchKey());
        }
        launchWatchReconnect(task, 1);
    }

    /**
     * 指数退避重连 Watch（<b>无限重试</b>，仅告警降频）。
     * <p>
     * 同一条 Watch 同时只有一条重连链。全量拉取失败或建连失败时由本方法接着排下一轮；
     * 断流入口是 {@link #onWatchLost}，它已经占住链，不经过这里，避免二次 CAS 把重连丢掉。
     * <p>
     * 退避策略：1s, 2s, 4s, 8s, 16s, 30s, 30s...（封顶 30s，永不放弃）。
     * 连续失败越过 {@link #FAILURE_ALERT_THRESHOLD} 次后按
     * {@link #FAILURE_LOG_THROTTLE} 降频打 ERROR 并计 persistent_failure 指标。
     *
     * @param task    Watch 任务
     * @param attempt 当前重试次数（首次为 1）
     */
    private void scheduleWatchReconnect(WatchTask task, int attempt) {
        if (closed.get()) {
            log.info("etcd Registry 已关闭, 跳过 Watch 重连, watchKey={}", task.watchKey());
            return;
        }
        if (!task.generation().tryArm()) {
            return;
        }
        launchWatchReconnect(task, attempt);
    }

    /**
     * 调用方已经占住重连链。苏醒后的顺序见 {@link WatchGeneration}。
     */
    private void launchWatchReconnect(WatchTask task, int attempt) {
        if (closed.get()) {
            task.generation().disarm();
            log.info("etcd Registry 已关闭, 跳过 Watch 重连, watchKey={}", task.watchKey());
            return;
        }

        String serverType = task.serverType();
        MetricsManager.increment(EtcdMetric.WATCH_RECONNECT_ATTEMPT, "serverType", serverType);

        long delayMs = backoffMillis(attempt);
        if (attempt <= FAILURE_ALERT_THRESHOLD) {
            log.info("etcd Watch 将在 {}ms 后重连, watchKey={}, attempt={}", delayMs, task.watchKey(), attempt);
        } else if ((attempt - FAILURE_ALERT_THRESHOLD) % FAILURE_LOG_THROTTLE == 1) {
            log.error("etcd Watch 已连续重连失败 {} 次（仍在无限退避重试, 间隔 {}ms）, watchKey={}; "
                    + "请检查 etcd 连通性", attempt - 1, delayMs, task.watchKey());
            MetricsManager.increment(EtcdMetric.WATCH_RECONNECT_PERSISTENT_FAILURE,
                    "serverType", serverType);
        }

        Thread.ofVirtual().name("etcd-watch-reconnect-" + serverType).start(() -> {
            boolean replaced = false;
            try {
                if (!sleepQuietly(delayMs) || closed.get()) {
                    return;
                }
                // 先作废旧监听器，再关 Watcher：close() 同步 onCompleted 读到的已是下一代际。
                retireWatcher(task);
                replaced = true;
                // 解除单飞必须在 tryWatch 之前，新流当场结束才能再武装。
                task.generation().disarm();
                if (tryWatch(task)) {
                    log.info("etcd Watch 重连成功, watchKey={}, attempt={}", task.watchKey(), attempt);
                    MetricsManager.increment(EtcdMetric.WATCH_RECONNECT_SUCCESS, "serverType", serverType);
                } else {
                    MetricsManager.increment(EtcdMetric.WATCH_RECONNECT_FAILURE, "serverType", serverType);
                    scheduleWatchReconnect(task, attempt + 1);
                }
            } finally {
                if (!replaced) {
                    task.generation().disarm();
                }
            }
        });
    }

    /** 推进代际并关闭当前 Watcher。关闭引起的断流回调因代际不符被忽略。 */
    private void retireWatcher(WatchTask task) {
        task.generation().replace();
        Watch.Watcher oldWatcher = watchers.remove(task.watchKey());
        if (oldWatcher == null) {
            return;
        }
        try {
            oldWatcher.close();
        } catch (Exception ignored) {
        }
    }

    // ======================== 注册自愈 ========================

    /**
     * 指数退避重新注册自身到 etcd（KeepAlive 流断开或 lease 失效后触发，<b>无限重试</b>）。
     * <p>
     * 触发场景：调试断点把 KeepAlive 线程挂起超过 TTL → lease 过期 → etcd 自动删 key →
     * KeepAlive 流报错（NOT_FOUND: lease not found）→ 走自愈；etcd 短暂不可用同理。
     * <p>
     * 退避策略：1s, 2s, 4s, 8s, 16s, 30s, 30s...（封顶 30s，永不放弃 —— 放弃只会让
     * 进程活着却永久无法被发现，必须人工重启，毫无价值）。连续失败越过
     * {@link #FAILURE_ALERT_THRESHOLD} 次后按 {@link #FAILURE_LOG_THROTTLE} 降频告警。
     *
     * @param attempt 当前重试次数（首次为 1）
     */
    private void scheduleReRegister(int attempt) {
        if (closed.get()) {
            log.info("etcd Registry 已关闭, 跳过注册自愈");
            return;
        }

        ServiceInstance instance = this.selfInstance;
        if (instance == null) {
            log.warn("etcd 注册自愈跳过: selfInstance 未初始化（尚未首次注册）");
            return;
        }
        // 指标 tag 必须是 String：serverType 是 proto 枚举，统一用 etcd 短名（如 "game"）
        String typeName = ServerTypes.toEtcdName(instance.getServerType());
        MetricsManager.increment(EtcdMetric.REGISTER_RECOVER_ATTEMPT, "serverType", typeName);

        long delayMs = backoffMillis(attempt);
        if (attempt <= FAILURE_ALERT_THRESHOLD) {
            log.info("etcd 注册自愈将在 {}ms 后执行, attempt={}, instance={}", delayMs, attempt, instance);
        } else if ((attempt - FAILURE_ALERT_THRESHOLD) % FAILURE_LOG_THROTTLE == 1) {
            log.error("etcd 注册自愈已连续失败 {} 次（仍在无限退避重试, 间隔 {}ms）, instance={}; "
                    + "本进程当前无法被服务发现, 请检查 etcd 连通性", attempt - 1, delayMs, instance);
            MetricsManager.increment(EtcdMetric.REGISTER_RECOVER_PERSISTENT_FAILURE,
                    "serverType", typeName);
        }

        Thread.ofVirtual().name("etcd-register-recover").start(() -> {
            if (!sleepQuietly(delayMs) || closed.get()) {
                return;
            }

            try {
                doRegister(instance);
                log.info("etcd 注册自愈成功, 新 leaseId={}, attempt={}, instance={}", leaseId, attempt, instance);
                MetricsManager.increment(EtcdMetric.REGISTER_RECOVER_SUCCESS, "serverType", typeName);
            } catch (Exception e) {
                if (closed.get()) {
                    return;
                }
                log.error("etcd 注册自愈失败, attempt={}, e: ", attempt, e);
                MetricsManager.increment(EtcdMetric.REGISTER_RECOVER_FAILURE, "serverType", typeName);
                scheduleReRegister(attempt + 1);
            }
        });
    }

    // ======================== 周期对账 ========================

    /**
     * 启动周期对账循环（幂等，只启动一次；随 {@link #register} 调用）。
     * <p>
     * 存在的意义：{@link #scheduleReRegister} 与 {@link #scheduleWatchReconnect} 都是
     * <b>回调驱动</b>的 —— 必须先收到 KeepAlive/Watch 的错误回调才会自愈。以下场景收不到回调，
     * 只能靠主动对账兜底：
     * <ul>
     *   <li>运维手动 {@code etcdctl del} 掉本节点 key，或 lease 被外部 revoke</li>
     *   <li>etcd 数据回滚/从旧快照恢复，key 凭空消失</li>
     *   <li>Watch 流「假死」：TCP 未断、也无 error 回调，但已收不到事件</li>
     * </ul>
     * 周期为 {@code max(TTL/2, 2s)}：既能在 lease 过期前后快速发现，也不会给 etcd 压力。
     */
    private void startReconcileLoop() {
        if (!reconcileStarted.compareAndSet(false, true)) {
            return;
        }
        long intervalMs = Math.max(leaseTtlSeconds * 1000L / 2, 2000L);
        Thread.ofVirtual().name("etcd-reconcile").start(() -> {
            log.info("etcd 周期对账循环已启动, 间隔={}ms", intervalMs);
            while (!closed.get()) {
                if (!sleepQuietly(intervalMs)) {
                    return;
                }
                if (closed.get()) {
                    return;
                }
                try {
                    reconcileSelfRegistration();
                    reconcileDirectories();
                } catch (Exception e) {
                    log.warn("etcd 周期对账轮次异常（下一轮继续）, e: {}", e.toString());
                }
            }
            log.info("etcd 周期对账循环已退出");
        });
    }

    /**
     * 校验自身 key 仍在 etcd 中；缺失则立即补注册。
     */
    private void reconcileSelfRegistration() {
        ServiceInstance instance = this.selfInstance;
        if (instance == null || closed.get()) {
            return;
        }
        String key = instance.toEtcdKey(namespace);
        try {
            GetResponse response = etcdClient.getKVClient()
                    .get(ByteSequence.from(key, StandardCharsets.UTF_8))
                    .get(5, TimeUnit.SECONDS);
            if (!response.getKvs().isEmpty()) {
                return;
            }
            log.warn("etcd 对账发现自身 key 缺失, 立即补注册: key={}, leaseId={}", key, leaseId);
            MetricsManager.increment(EtcdMetric.REGISTER_RECONCILE_REPAIR,
                    "serverType", ServerTypes.toEtcdName(instance.getServerType()));
            doRegister(instance);
            log.info("etcd 自身 key 补注册成功, 新 leaseId={}", leaseId);
        } catch (Exception e) {
            if (!closed.get()) {
                log.warn("etcd 自身注册对账失败（下一轮重试）, key={}, e: {}", key, e.toString());
            }
        }
    }

    /**
     * 对所有已登记的 Watch 任务做目录对账（补齐遗漏的上线、剔除幽灵下线）。
     * <p>
     * 若某任务当前没有活跃 Watcher（说明重连尚未成功），跳过 —— 交给重连链处理，
     * 避免与重连并发拉取。
     */
    private void reconcileDirectories() {
        for (WatchTask task : watchTasks.values()) {
            if (closed.get()) {
                return;
            }
            if (!watchers.containsKey(task.watchKey())) {
                continue;
            }
            try {
                syncFull(task, ByteSequence.from(task.prefix(namespace), StandardCharsets.UTF_8));
            } catch (Exception e) {
                MetricsManager.increment(EtcdMetric.DIRECTORY_SYNC_FAILURE,
                        "serverType", task.serverType());
                log.warn("etcd 目录对账失败（下一轮重试）, watchKey={}, e: {}", task.watchKey(), e.toString());
            }
        }
    }

    // ======================== 通用工具 ========================

    /**
     * 指数退避时长：1s, 2s, 4s, 8s, 16s, 32s→封顶 30s。
     */
    private static long backoffMillis(int attempt) {
        int shift = Math.min(Math.max(attempt, 1) - 1, 5);
        return Math.min(1000L * (1L << shift), 30_000L);
    }

    /**
     * 可中断休眠。
     *
     * @return false 表示被中断（调用方应立即退出）
     */
    private static boolean sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 关闭注册中心（注销 + 停止 Watch + 关闭 etcd 客户端）
     */
    public void close() {
        closed.set(true);
        // 停止所有 Watcher
        for (var entry : watchers.entrySet()) {
            try {
                entry.getValue().close();
            } catch (Exception e) {
                log.error("关闭 etcd Watcher 异常, serverType={}, e: ", entry.getKey(), e);
            }
        }
        watchers.clear();
        watchTasks.clear();

        // 停止 KeepAlive
        if (keepAliveClient != null) {
            try {
                keepAliveClient.close();
            } catch (Exception e) {
                log.error("关闭 KeepAlive 异常: ", e);
            }
        }

        // Revoke Lease（主动注销）
        if (leaseId >= 0) {
            try {
                etcdClient.getLeaseClient().revoke(leaseId).get(5, TimeUnit.SECONDS);
                log.info("etcd 服务注销成功, leaseId={}", leaseId);
            } catch (TimeoutException e) {
                // 停机时 etcd 无响应：lease 会在 TTL 到期后自动删除，节点同样下线，降级为 WARN
                log.warn("etcd 注销超时（lease 将在 TTL={}s 到期后自动删除）, leaseId={}", leaseTtlSeconds, leaseId);
            } catch (Exception e) {
                log.error("etcd 注销异常: ", e);
            }
        }

        // 关闭 etcd 客户端
        etcdClient.close();
        log.info("etcd ServiceRegistry 已关闭");
    }

    static NodeKey parseNodeKeyFromKey(String key) {
        try {
            String[] parts = key.split("/");
            if (parts.length < 3) {
                throw new IllegalArgumentException("节点 Key 缺少 type/group/id 段");
            }
            String serverType = parts[parts.length - 3];
            String group = parts[parts.length - 2];
            int serverId = Integer.parseInt(parts[parts.length - 1]);
            return new NodeKey(ServerTypes.fromConfig(serverType), group, serverId);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("解析 etcd 节点 Key 失败: " + key, e);
        }
    }

    private static void applyNodeKey(ServiceInstance instance, NodeKey nodeKey) {
        instance.setServerType(nodeKey.serverType());
        instance.setGroup(nodeKey.group());
        instance.setServerId(nodeKey.serverId());
    }

    /**
     * 节点变更回调
     */
    public interface NodeChangeListener {
        /**
         * 节点新增或元数据变更（host/port/group/metadata 漂移，值语义
         * {@code equals} 比较）时触发——<b>变化通知</b>语义，不做周期性重复通知
         * （Watch 增量事件天然满足；周期全量对账仅变化时回调）。
         *
         * @param instance 新增 / 变更后的节点实例
         */
        void onNodeAdded(ServiceInstance instance);

        void onNodeRemoved(NodeKey nodeKey);

        /**
         * 全量对账完成回调（Watch 首次建立 / 重连 / 周期对账循环每轮均触发，
         * 周期间隔为 {@code max(leaseTtl/2, 2s)}）。
         * <p>
         * 与逐节点的 {@link #onNodeAdded}/{@link #onNodeRemoved} 不同，本回调
         * 表达「本轮 etcd 快照已对齐本地缓存」这一整体事实，可用于跨轮次的
         * 节点缺失统计（如 gateway 判定某 game 节点连续 N 轮对账仍无节点后
         * 刷掉其客户端连接）。
         * <p>
         * 回调运行在对账虚拟线程 / event-loop 上，实现方必须非阻塞。
         *
         * @param serverType    服务类型（etcd 短名，如 "game"）
         * @param etcdNodeCount 本轮对账从 etcd 拉到的节点数（差集剔除前）
         */
        default void onReconcileCompleted(String serverType, int etcdNodeCount) {
        }
    }
}
