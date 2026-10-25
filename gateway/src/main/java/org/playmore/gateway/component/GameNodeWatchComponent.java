package org.playmore.gateway.component;

import com.google.inject.Inject;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.config.AppContext;
import org.playmore.api.disruptor.task.impl.AsyncTask;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.GatewayMetric;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.grpc.EtcdServiceRegistry;
import org.playmore.common.transport.grpc.GrpcTransportLauncher;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * game 节点缺失监听组件（gateway 侧）—— game 崩溃 / kill -9 / lease 过期无人通知时的兜底断连。
 * <p>
 * 优雅停机路径已有 game → RPC {@code notifyServerOffline} → {@code disConnectServer} 的
 * 主动通知；本组件补上服务发现路径：watch etcd 的 game 目录，某 gameServerId 连续
 * N 轮全量对账仍未出现在 etcd（对账完成钩子 {@code onReconcileCompleted}，周期约
 * {@code max(leaseTtl/2, 2s)}），即刷掉绑定该 game 的全部客户端连接（复用
 * {@code VertxWebSocketServerComponent#disConnectServer}，幂等）。
 * <p>
 * 防抖语义：节点消失当轮对账记缺失 1 次，之后每轮对账仍缺失则 +1；
 * 任一 group 的同 serverId 节点恢复上线即清零。阈值默认 3 轮（TTL=10s 时约 30s），
 * 容忍 etcd 抖动与单轮对账失败。
 * <p>
 * 配置：
 * <pre>
 * transport.etcd.game-offline-kick {
 *   enabled = true
 *   miss-threshold = 3
 * }
 * </pre>
 * <p>
 * 回调运行在 etcd watch event-loop / 对账虚拟线程上，本组件所有回调只做
 * 无锁并发容器操作；踢人动作提交 {@link GateExecutorComponent} 异步执行。
 *
 * @author playmore
 */
@Log4j2
public class GameNodeWatchComponent implements ComponentLifecycle {

    /**
     * watch 的服务类型（etcd 短名）
     */
    private static final String WATCH_SERVER_TYPE = "game";

    private final GrpcTransportLauncher transportLauncher;
    private final GateServerComponent gateServerComponent;

    /**
     * game 节点连续缺失计数：gameServerId → 缺失轮数。
     * <p>
     * 读写方均为 etcd watch 回调（event-loop / etcd-reconcile 虚拟线程），
     * 全部为无锁并发容器操作。
     */
    private final ConcurrentHashMap<Integer, AtomicInteger> missingCounts = new ConcurrentHashMap<>();

    @Inject
    public GameNodeWatchComponent(GrpcTransportLauncher transportLauncher,
                                  GateServerComponent gateServerComponent) {
        this.transportLauncher = transportLauncher;
        this.gateServerComponent = gateServerComponent;
    }

    @Override
    public String name() {
        return "game-node-watch";
    }

    @Override
    public void start() {
        if (!AppConfig.getBoolean("transport.etcd.game-offline-kick.enabled", true)) {
            log.info("[start] game 节点缺失踢人已配置关闭（transport.etcd.game-offline-kick.enabled=false）");
            return;
        }
        int missThreshold = AppConfig.getInt("transport.etcd.game-offline-kick.miss-threshold", 3);
        transportLauncher.getRegistry().watch(WATCH_SERVER_TYPE, new EtcdServiceRegistry.NodeChangeListener() {
            @Override
            public void onNodeAdded(ServiceInstance instance) {
                handleNodeAdded(instance);
            }

            @Override
            public void onNodeRemoved(NodeKey nodeKey) {
                handleNodeRemoved(nodeKey);
            }

            @Override
            public void onReconcileCompleted(String serverType, int etcdNodeCount) {
                checkMissing(etcdNodeCount == 0
                        ? Set.of()
                        : currentAliveServerIds(), missThreshold);
            }
        });
        log.info("[start] game 节点缺失监听已启动: miss-threshold={}（连续 {} 轮对账无节点则刷掉对应客户端）",
                missThreshold, missThreshold);
    }

    @Override
    public void stop() {
        missingCounts.clear();
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }

    /**
     * 节点上线回调入口（包私有，便于单测驱动）：任一 group 的同 serverId 节点
     * 出现即视为恢复，清除缺失计数。
     */
    void handleNodeAdded(ServiceInstance instance) {
        missingCounts.remove(instance.getServerId());
    }

    /**
     * 节点消失回调入口（包私有，便于单测驱动）：watch DELETE / 对账剔除幽灵
     * 触发，登记计数，等后续对账轮次确认。
     */
    void handleNodeRemoved(NodeKey nodeKey) {
        missingCounts.computeIfAbsent(nodeKey.serverId(), _ -> new AtomicInteger());
    }

    /**
     * 当前 etcd 缓存中存活的 game serverId 集合（对账后的本地缓存即权威快照）。
     */
    private Set<Integer> currentAliveServerIds() {
        return transportLauncher.getRegistry().getCachedInstances(WATCH_SERVER_TYPE).stream()
                .map(ServiceInstance::getServerId)
                .collect(Collectors.toSet());
    }

    /**
     * 对账完成后的缺失检查：仍缺失的轮数 +1，达到阈值提交异步踢人；已恢复的清零。
     * <p>
     * 包私有 + 快照参数化：便于单测（快照由调用方给定，踢人可被子类拦截）。
     *
     * @param aliveServerIds 本轮对账后仍存活的 game serverId 快照
     * @param missThreshold  连续缺失踢人阈值
     */
    void checkMissing(Set<Integer> aliveServerIds, int missThreshold) {
        if (missingCounts.isEmpty()) {
            return;
        }
        for (Map.Entry<Integer, AtomicInteger> entry : missingCounts.entrySet()) {
            int gameServerId = entry.getKey();
            if (aliveServerIds.contains(gameServerId)) {
                // 节点已恢复：清零
                missingCounts.remove(gameServerId, entry.getValue());
                continue;
            }
            int misses = entry.getValue().incrementAndGet();
            MetricsManager.increment(GatewayMetric.ETCD_GAME_NODE_MISSING,
                    "server_id", String.valueOf(gameServerId));
            if (misses < missThreshold) {
                log.warn("game 节点连续缺失 {}/{} 轮, gameServerId={}", misses, missThreshold, gameServerId);
                continue;
            }
            // 达到阈值：移除计数（防止后续对账重复踢）并异步踢人
            missingCounts.remove(gameServerId, entry.getValue());
            kickGameServer(gameServerId);
        }
    }

    /**
     * 刷掉绑定该 game 的全部客户端连接（提交执行器：对账回调线程不做阻塞/IO）。
     * <p>
     * 包私有：单测可覆写拦截。
     */
    void kickGameServer(int gameServerId) {
        AppContext.getBean(GateExecutorComponent.class).publishNoOrderReceiveTask(new AsyncTask() {
            @Override
            protected void action() {
                try {
                    int kicked = gateServerComponent.getGatewayNettyServer()
                            .disConnectServer(gameServerId, "etcd 节点连续缺失超阈值");
                    MetricsManager.increment(GatewayMetric.ETCD_GAME_NODE_MISSING_KICKED, kicked,
                            "server_id", String.valueOf(gameServerId));
                    log.warn("game 节点缺失超阈值, 已刷掉对应客户端, gameServerId={}, kicked={}",
                            gameServerId, kicked);
                } catch (Exception e) {
                    log.error("game 节点缺失踢人异常, gameServerId={}, e: {}", gameServerId, e);
                }
            }
        });
    }
}
