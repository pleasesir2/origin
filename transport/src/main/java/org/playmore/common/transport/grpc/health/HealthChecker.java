package org.playmore.common.transport.grpc.health;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.util.TimerDefine;
import org.playmore.common.transport.util.TracedTimer;
import org.playmore.common.util.VertxHolder;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * 基于调用结果的节点健康状态机。
 * <p>
 * 连续失败达到阈值后进入 {@link HealthState#UNHEALTHY}；等待检查间隔后只进入
 * {@link HealthState#HALF_OPEN}，不会无条件恢复。半开状态仅允许一个探测调用，成功后恢复，
 * 失败后重新摘除。
 */
public class HealthChecker {

    private static final Logger log = LogManager.getLogger(HealthChecker.class);

    private final int failureThreshold;
    private final long checkIntervalSeconds;
    private final ConcurrentHashMap<NodeKey, AtomicInteger> failureCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<NodeKey, HealthState> states = new ConcurrentHashMap<>();
    private final Set<NodeKey> halfOpenProbes = ConcurrentHashMap.newKeySet();

    private volatile HealthCheckCallback callback;
    private volatile long timerId = -1;

    public HealthChecker(int failureThreshold, long checkIntervalSeconds) {
        if (failureThreshold <= 0 || checkIntervalSeconds <= 0) {
            throw new IllegalArgumentException("非法健康检查配置: threshold=" + failureThreshold
                    + ", interval=" + checkIntervalSeconds);
        }
        this.failureThreshold = failureThreshold;
        this.checkIntervalSeconds = checkIntervalSeconds;
    }

    public void start(HealthCheckCallback callback) {
        this.callback = callback;
        // 入口级追踪统一由 TracedTimer 包装（每次半开窗扫描一条 root trace）
        timerId = TracedTimer.setPeriodic(checkIntervalSeconds * 1000,
                TimerDefine.RpcHealthHalfOpen, ignored -> openHalfOpenWindow());
        log.info("[start] RPC 健康状态机已启动, 失败阈值={}, 半开间隔={}s",
                failureThreshold, checkIntervalSeconds);
    }

    public void recordSuccess(NodeKey nodeKey) {
        failureCounts.computeIfAbsent(nodeKey, ignored -> new AtomicInteger()).set(0);
        HealthState previous = states.getOrDefault(nodeKey, HealthState.HEALTHY);
        halfOpenProbes.remove(nodeKey);
        if (previous == HealthState.HALF_OPEN && states.replace(nodeKey, HealthState.HALF_OPEN, HealthState.HEALTHY)) {
            MetricsManager.increment("rpc.health.transition", "from", "half_open", "to", "healthy",
                    "serverType", nodeKey.serverType().name());
            log.info("节点半开探测成功，恢复健康: nodeKey={}", nodeKey);
            if (callback != null) {
                callback.onNodeRecovered(nodeKey);
            }
        }
    }

    public void recordFailure(NodeKey nodeKey) {
        HealthState state = states.getOrDefault(nodeKey, HealthState.HEALTHY);
        if (state == HealthState.HALF_OPEN) {
            halfOpenProbes.remove(nodeKey);
            states.put(nodeKey, HealthState.UNHEALTHY);
            failureCounts.computeIfAbsent(nodeKey, ignored -> new AtomicInteger()).set(failureThreshold);
            MetricsManager.increment("rpc.health.transition", "from", "half_open", "to", "unhealthy",
                    "serverType", nodeKey.serverType().name());
            log.warn("节点半开探测失败，重新摘除: nodeKey={}", nodeKey);
            if (callback != null) {
                callback.onNodeUnhealthy(nodeKey);
            }
            return;
        }
        if (state == HealthState.UNHEALTHY) {
            return;
        }

        int failures = failureCounts.computeIfAbsent(nodeKey, ignored -> new AtomicInteger()).incrementAndGet();
        if (failures >= failureThreshold) {
            HealthState previous = states.put(nodeKey, HealthState.UNHEALTHY);
            if (previous != HealthState.UNHEALTHY) {
                MetricsManager.increment("rpc.health.transition", "from", "healthy", "to", "unhealthy",
                        "serverType", nodeKey.serverType().name());
                log.warn("节点连续失败 {} 次，摘除: nodeKey={}", failures, nodeKey);
                if (callback != null) {
                    callback.onNodeUnhealthy(nodeKey);
                }
            }
        }
    }

    public HealthState getState(NodeKey nodeKey) {
        return states.getOrDefault(nodeKey, HealthState.HEALTHY);
    }

    public boolean isHealthy(NodeKey nodeKey) {
        return getState(nodeKey) == HealthState.HEALTHY;
    }

    /**
     * 节点是否可进入候选集。半开节点已有探测调用时不可再次选择。
     */
    public boolean isAvailable(NodeKey nodeKey) {
        HealthState state = getState(nodeKey);
        return state == HealthState.HEALTHY
                || state == HealthState.HALF_OPEN && !halfOpenProbes.contains(nodeKey);
    }

    /**
     * 在目标最终选定后获取调用许可。半开状态仅一个调用能成功获取。
     */
    public boolean tryAcquire(NodeKey nodeKey) {
        return switch (getState(nodeKey)) {
            case HEALTHY -> true;
            case UNHEALTHY -> false;
            case HALF_OPEN -> halfOpenProbes.add(nodeKey);
        };
    }

    public Set<NodeKey> getUnhealthyNodes() {
        return states.entrySet().stream()
                .filter(entry -> entry.getValue() == HealthState.UNHEALTHY)
                .map(java.util.Map.Entry::getKey)
                .collect(Collectors.toUnmodifiableSet());
    }

    public void removeNode(NodeKey nodeKey) {
        failureCounts.remove(nodeKey);
        states.remove(nodeKey);
        halfOpenProbes.remove(nodeKey);
    }

    void openHalfOpenWindow() {
        states.forEach((nodeKey, state) -> {
            if (state == HealthState.UNHEALTHY
                    && states.replace(nodeKey, HealthState.UNHEALTHY, HealthState.HALF_OPEN)) {
                halfOpenProbes.remove(nodeKey);
                MetricsManager.increment("rpc.health.transition", "from", "unhealthy", "to", "half_open",
                        "serverType", nodeKey.serverType().name());
                log.info("节点进入半开状态，等待单次探测调用: nodeKey={}", nodeKey);
            }
        });
    }

    public void shutdown() {
        if (timerId != -1) {
            VertxHolder.vertx.cancelTimer(timerId);
            timerId = -1;
        }
        failureCounts.clear();
        states.clear();
        halfOpenProbes.clear();
        log.info("RPC 健康状态机已关闭");
    }

    public enum HealthState {
        HEALTHY,
        UNHEALTHY,
        HALF_OPEN
    }

    public interface HealthCheckCallback {
        void onNodeUnhealthy(NodeKey nodeKey);

        void onNodeRecovered(NodeKey nodeKey);
    }
}
