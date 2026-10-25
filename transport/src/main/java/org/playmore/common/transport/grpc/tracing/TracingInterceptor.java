package org.playmore.common.transport.grpc.tracing;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.TracingMetric;
import org.playmore.common.transport.grpc.interceptor.RpcContext;
import org.playmore.common.transport.grpc.interceptor.RpcInterceptor;
import org.playmore.common.transport.grpc.provider.ProviderFutureProxyFactory;

/**
 * gRPC CLIENT 侧链路追踪拦截器（异步生命周期模型）
 * <p>
 * 每次逻辑调用在 {@link #begin} 创建独立的 CLIENT Span 并把携带该 Span 的 OTel Context
 * 写入 {@link RpcContext#setCallTraceContext(Context)}；Span 在调用<b>最终落定</b>
 * （成功 / 失败 / 超时 / 取消 / failover 重试耗尽）时经 {@code complete} 结束——
 * 耗时覆盖真实网络等待，重试以 {@code rpc.retry} 事件记录在同一条 Span 上
 * （见 doc/refactor/opentelemetry-tracing-unification-plan.md §7.2）。
 * <p>
 * 与旧实现的本质区别：
 * <ul>
 *   <li><b>无 ThreadLocal</b>：旧实现用 ThreadLocal 保存 callContext，但 gRPC 回调可能
 *       换线程执行，读到的会是别的调用的上下文（串链路）。现在状态显式挂在
 *       {@link RpcContext} 上随调用传递；</li>
 *   <li><b>Scope 不跨异步</b>：本拦截器从不 makeCurrent 跨越异步边界；需要日志对齐时
 *       由调用方用 {@link OTelInitializer#activate(Context)} 短暂激活并恢复；</li>
 *   <li><b>Header 注入用捕获的 Context</b>：出站 traceparent 从
 *       {@code ctx.getCallTraceContext()} 注入，而非回调里读 {@code Context.current()}。</li>
 * </ul>
 * Span 属性名遵循 OTel 语义约定（rpc.system / rpc.service / rpc.method /
 * server.address），自定义键限定在下方常量（受控集合）。
 *
 * @author zhangpeng
 */
public class TracingInterceptor implements RpcInterceptor {

    // ==================== Span 属性键（受控集合，替代 semconv 依赖） ====================

    /** RPC 系统（固定 grpc） */
    private static final AttributeKey<String> RPC_SYSTEM = AttributeKey.stringKey("rpc.system");
    /** 契约接口名（如 RpcGameService） */
    private static final AttributeKey<String> RPC_SERVICE = AttributeKey.stringKey("rpc.service");
    /** 方法名 */
    private static final AttributeKey<String> RPC_METHOD = AttributeKey.stringKey("rpc.method");
    /** 调用类型（CAST / CALL / BROADCAST，项目自定义键） */
    private static final AttributeKey<String> RPC_CALL_TYPE = AttributeKey.stringKey("rpc.call_type");
    /** 目标节点地址（sendRequest 选中节点后由调用方补充） */
    public static final AttributeKey<String> SERVER_ADDRESS = AttributeKey.stringKey("server.address");
    /** 整个逻辑调用耗时（含重试，毫秒；项目自定义键，便于后端直接筛选） */
    public static final AttributeKey<Long> RPC_DURATION_MS = AttributeKey.longKey("rpc.duration_ms");
    /** 广播 fan-out 成功节点数（项目自定义键） */
    public static final AttributeKey<Long> RPC_FANOUT_SUCCESS = AttributeKey.longKey("rpc.fanout.success");
    /** 广播 fan-out 失败节点数（项目自定义键） */
    public static final AttributeKey<Long> RPC_FANOUT_FAILURE = AttributeKey.longKey("rpc.fanout.failure");
    /** 重试事件：第几次尝试 */
    private static final AttributeKey<Long> RPC_RETRY_ATTEMPT = AttributeKey.longKey("rpc.retry.attempt");
    /** 重试事件：上一次尝试的失败原因 */
    private static final AttributeKey<String> RPC_RETRY_ERROR = AttributeKey.stringKey("rpc.retry.error");

    @Override
    public InterceptorState begin(RpcContext context) {
        Context callerContext = Context.current();
        // Vert.x EventLoop 盲区补齐：gRPC 入站的 serverContext 挂在 Vert.x context local
        //（从不做 makeCurrent），仅读 Context.current() 会把本应挂上游链路的出站调用
        // 全部断成新的 root trace（详见 ContextSnapshot.capture 同款查找顺序）
        if (!io.opentelemetry.api.trace.Span.fromContext(callerContext).getSpanContext().isValid()) {
            Context contextLocal = ProviderFutureProxyFactory.currentOtelContext();
            if (contextLocal != null) {
                callerContext = contextLocal;
            }
        }
        if (!OTelInitializer.isEnabled()) {
            // SDK 未安装（未加载 Agent）：不建 Span；出站注入由调用方走旧 header 兜底
            context.setCallTraceContext(callerContext);
            return null;
        }
        boolean hasParent = io.opentelemetry.api.trace.Span.fromContext(callerContext)
                .getSpanContext().isValid();
        if (!hasParent) {
            // 断链诊断：出站无有效父上下文意味着某个异步边界的快照捕获/恢复漏了，
            // 新 root 指标非零时按 service/method 定位断点
            MetricsManager.increment(TracingMetric.OUTBOUND_ROOT_SPAN_CREATED,
                    "service", context.getInterfaceName(), "method", context.getMethod());
        }
        SpanBuilder builder = OTelInitializer.getTracer()
                .spanBuilder(context.getInterfaceName() + "/" + context.getMethod())
                .setSpanKind(SpanKind.CLIENT)
                .setParent(callerContext);
        Span span = builder.startSpan();
        if (span.isRecording()) {
            span.setAttribute(RPC_SYSTEM, "grpc")
                    .setAttribute(RPC_SERVICE, context.getInterfaceName())
                    .setAttribute(RPC_METHOD, context.getMethod())
                    .setAttribute(RPC_CALL_TYPE, context.getCallType().name());
        }
        context.setCallTraceContext(callerContext.with(span));
        return new TracingState(span);
    }

    @Override
    public void complete(RpcContext context, InterceptorState state, long costMs, Throwable error) {
        if (state instanceof TracingState tracingState) {
            tracingState.finish(costMs, error);
        }
    }

    /**
     * 单次逻辑调用的 CLIENT Span 状态（随 RpcInvocation 传递，无任何 ThreadLocal）
     */
    private record TracingState(Span span) implements InterceptorState {

        @Override
        public void complete(RpcContext context, long costMs, Throwable error) {
            finish(costMs, error);
        }

        @Override
        public void onRetry(RpcContext context, int attempt, Throwable error) {
            if (!span.isRecording()) {
                return;
            }
            span.addEvent("rpc.retry", Attributes.of(
                    RPC_RETRY_ATTEMPT, (long) attempt,
                    RPC_RETRY_ERROR, String.valueOf(error)));
        }

        private void finish(long costMs, Throwable error) {
            if (error != null) {
                span.setStatus(StatusCode.ERROR, error.getClass().getSimpleName());
                if (span.isRecording()) {
                    span.recordException(error);
                }
            }
            if (span.isRecording()) {
                span.setAttribute(RPC_DURATION_MS, costMs);
            }
            span.end();
        }
    }
}
