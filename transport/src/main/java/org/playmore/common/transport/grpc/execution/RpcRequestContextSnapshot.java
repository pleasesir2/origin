package org.playmore.common.transport.grpc.execution;

import io.opentelemetry.context.Context;

/**
 * 入站请求上下文的不可变快照（doc/refactor/47 §3.5）
 * <p>
 * EventLoop 入口一次性捕获，随 {@link RpcExecutionTask} 传入虚拟线程执行；
 * 执行期间用 {@code OTel Context.makeCurrent()} 与 MDC scope 恢复，
 * 避免把请求级可变值当成 Context 级全局状态（执行域 Context 会被多个请求复用）。
 *
 * @param otelContext 含 SERVER Span 的 OTel Context（业务子 Span 自动挂链）
 * @param traceId     入站确定的 traceId（可能为 null：无有效 Span 且无旧 header）
 * @param roleId      {@code x-role-id} 业务元数据（可能为 null）
 * @author zhangpeng
 */
public record RpcRequestContextSnapshot(Context otelContext, String traceId, String roleId) {

    /** 是否携带有效链路（决定虚拟线程内 MDC 是否补 traceId 兜底） */
    public boolean hasValidSpan() {
        return otelContext != null && io.opentelemetry.api.trace.Span
                .fromContext(otelContext).getSpanContext().isValid();
    }
}
