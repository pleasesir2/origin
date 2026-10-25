package org.playmore.account.verticle.http;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.vertx.core.Handler;
import io.vertx.ext.web.RoutingContext;
import org.apache.logging.log4j.ThreadContext;
import org.playmore.common.transport.grpc.tracing.OTelInitializer;

/**
 * HTTP 请求级追踪上下文传递工具。
 * <p>
 * <b>背景</b>：{@code AccountHttpActor} 以 {@code ThreadingModel.VIRTUAL_THREAD} 部署，
 * Vert.x 虚拟线程上下文每派发一个 task 都会新起一条虚拟线程（thread-per-task）。
 * {@code TracingRouteHandler} 在请求入口线程写入的 MDC / OTel Context 均为 thread-local，
 * 一旦请求处理经过异步点（如 BodyHandler 读取请求体）后续体被重新派发，
 * 后续 handler 所在线程的 MDC 为空，日志中 {@code %X{trace_id}} / {@code %X{span_id}} 丢失，
 * 出站 gRPC 也无法继承入口 SERVER Span。
 * <p>
 * <b>方案</b>：把追踪上下文挂在请求级对象 {@link RoutingContext} 上（不依赖线程）：
 * <ol>
 *   <li>入口：{@code TracingRouteHandler} 创建 SERVER Span 后调用 {@link #attach} 存入 ctx；</li>
 *   <li>业务 handler：注册时用 {@link #traced} 包装，执行前从 ctx 恢复
 *       OTel Context（makeCurrent）并同步 traceId/spanId 到 MDC，执行后清理。</li>
 * </ol>
 *
 * @author playmore
 */
public final class HttpTraceContext {

    /**
     * RoutingContext local data 中存放 OTel Context 的 key
     */
    public static final String CONTEXT_KEY = "http.tracing.otel.context";

    private HttpTraceContext() {
    }

    /**
     * 入口调用：把当前 OTel Context 存入请求上下文，供后续任意线程上的 handler 恢复。
     */
    public static void attach(RoutingContext ctx) {
        ctx.put(CONTEXT_KEY, Context.current());
    }

    /**
     * 业务 handler 装饰器：执行前从请求上下文恢复追踪上下文，执行后清理。
     * <p>
     * 恢复语义：
     * <ul>
     *   <li>OTel 启用：{@code makeCurrent()} 使当前线程持有入口 Span ——
     *       日志 MDC 与出站 gRPC（TracingInterceptor 读取 Context.current()）同时受益；</li>
     *   <li>未存储（OTel 禁用或未经过 TracingRouteHandler，如 /health）：
     *       MDC 保持为空，不生成伪 traceId（无链路时日志无 trace 关联但语义真实，
     *       见 doc/refactor/opentelemetry-tracing-unification-plan.md §5.3）。</li>
     * </ul>
     * 清理语义：虚拟线程不复用，清理只是防御性 hygiene，避免极端情况下上下文残留。
     */
    public static Handler<RoutingContext> traced(Handler<RoutingContext> handler) {
        return ctx -> {
            Context otelContext = ctx.get(CONTEXT_KEY);
            if (otelContext != null) {
                try (Scope ignored = otelContext.makeCurrent()) {
                    OTelInitializer.syncMdcFromContext();
                    try {
                        handler.handle(ctx);
                    } finally {
                        ThreadContext.clearMap();
                    }
                }
                return;
            }
            // 无入口追踪上下文（OTel 未启用 / 跳过追踪的路径）：无 trace 直接执行
            try {
                handler.handle(ctx);
            } finally {
                ThreadContext.clearMap();
            }
        };
    }
}
