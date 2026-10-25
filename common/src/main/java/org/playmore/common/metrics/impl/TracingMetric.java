package org.playmore.common.metrics.impl;

import org.playmore.common.metrics.Metric;

/**
 * 链路追踪（OpenTelemetry）域指标
 * <p>
 * 兼容期迁移观测指标（见 doc/refactor/opentelemetry-tracing-unification-plan.md §7.5）：
 * 旧 gRPC 传播头（x-trace-id / x-span-id）双读双写期间需要计数指标确认新旧占比，
 * 指标归零并保持一个发布周期后可删除兼容代码。
 *
 * @author zhangpeng
 */
public enum TracingMetric implements Metric {

    /** Provider 端请求中，未携带 W3C traceparent、命中旧 x-trace-id/x-span-id 兜底提取的次数（tag: service=契约接口名） */
    LEGACY_HEADER_FALLBACK("tracing.legacy.header.fallback"),

    /** Client 端出站请求中，traceparent 注入失败回退写旧传播头的次数（tag: service=契约接口名） */
    LEGACY_HEADER_INJECT_FALLBACK("tracing.legacy.header.inject.fallback"),

    /**
     * Client 端出站调用无有效父上下文、CLIENT Span 被迫成为新链路根的次数（断链诊断）。
     * 非零即说明存在跨线程/异步边界的上下文丢失（tag: service=契约接口名, method=方法名）
     */
    OUTBOUND_ROOT_SPAN_CREATED("tracing.outbound.root.span.created"),

    /**
     * Provider 端入站请求提取不到任何上游链路（无 traceparent 且无旧 header）、
     * SERVER Span 被迫成为新链路根的次数（断链诊断；tag: service=契约接口名）
     */
    INBOUND_ROOT_SPAN_CREATED("tracing.inbound.root.span.created"),

    ;

    private final String metricName;

    TracingMetric(String metricName) {
        this.metricName = metricName;
    }

    @Override
    public String metricName() {
        return metricName;
    }
}
