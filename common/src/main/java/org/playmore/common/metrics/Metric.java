package org.playmore.common.metrics;

/**
 * 指标枚举契约（强制）。
 * <p>
 * 所有传给 {@link MetricsManager} 的指标都必须由实现此接口的枚举提供，
 * 禁止裸字符串字面量。详见 AGENTS.md §2 Metrics 指标命名规范。
 * <p>
 * 各业务域枚举放在 {@code org.playmore.common.metrics.impl} 下，例如
 * {@link org.playmore.common.metrics.impl.ActorMetric}、
 * {@link org.playmore.common.metrics.impl.DisruptorMetric} 等。
 *
 * @author playmore
 */
public interface Metric {

    /**
     * 返回点号分层的指标名（Prometheus / Micrometer 要求），如 {@code actor.message.duration}。
     * <p>
     * 默认实现返回 {@link #toString()}。实现枚举应通过重写 {@link #toString()} 来提供指标名。
     *
     * @return 指标名
     */
    default String metricName() {
        return toString();
    }
}
