package org.playmore.common.transport.grpc.cluster;

import lombok.Getter;

/**
 * 集群容错策略（对标 Dubbo Cluster）
 * <p>
 * 定义当 RPC 调用失败时的容错行为。不同策略适用于不同业务场景：
 * <ul>
 *   <li>{@link #FAILFAST} —— 快速失败，不重试（默认，适合写操作）</li>
 *   <li>{@link #FAILOVER} —— 自动重试其他节点（适合读操作或幂等操作）</li>
 *   <li>{@link #FAILSAFE} —— 安全失败，忽略异常（适合日志、监控等旁路调用）</li>
 *   <li>{@link #FAILBACK} —— 异步重试（调用失败后记录，后台定时重试）</li>
 * </ul>
 * <p>
 * 配置方式：
 * <pre>
 * transport.consumers = [
 *   { grpc-class = "...", providers = ["game"], load-balance = "round_robin", cluster = "failfast" }
 * ]
 * </pre>
 *
 * @author zhangpeng
 */
@Getter
public enum ClusterStrategy {

    /**
     * 快速失败（默认）
     * <p>
     * 调用失败立即抛出异常，不做任何重试。
     * 适用于：非幂等写操作（如扣钱、发货），重试可能导致数据不一致。
     */
    FAILFAST("failfast"),

    /**
     * 自动重试
     * <p>
     * 调用失败后自动重试其他可用节点，重试次数由配置决定。
     * 适用于：读操作或幂等写操作。
     * <p>
     * 注意：仅在连接失败或超时时重试，业务异常（如参数错误）不重试。
     */
    FAILOVER("failover"),

    /**
     * 安全失败
     * <p>
     * 调用失败时静默忽略，只记录日志，不抛出异常。
     * 适用于：旁路调用（日志上报、数据统计），失败不应影响主流程。
     */
    FAILSAFE("failsafe"),

    /**
     * 异步重试
     * <p>
     * 调用失败时记录到队列，由后台线程定时重试。
     * 适用于：最终一致性场景（如消息通知），允许短暂延迟但必须送达。
     */
    FAILBACK("failback");

    private final String value;

    ClusterStrategy(String value) {
        this.value = value;
    }

    /**
     * 根据配置字符串解析容错策略
     *
     * @param name 策略名称（不区分大小写）
     * @return 对应的策略枚举，无法识别时返回 FAILFAST
     */
    public static ClusterStrategy parse(String name) {
        if (name == null || name.isBlank()) {
            return FAILFAST;
        }
        for (ClusterStrategy strategy : values()) {
            if (strategy.value.equalsIgnoreCase(name.trim())) {
                return strategy;
            }
        }
        return FAILFAST;
    }
}
