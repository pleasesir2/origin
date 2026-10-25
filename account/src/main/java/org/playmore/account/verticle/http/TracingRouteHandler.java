package org.playmore.account.verticle.http;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.vertx.core.Handler;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.ext.web.RoutingContext;
import lombok.extern.log4j.Log4j2;
import org.apache.logging.log4j.ThreadContext;
import org.playmore.common.transport.grpc.tracing.OTelInitializer;
import org.playmore.common.util.MdcUtil;

/**
 * HTTP 入口分布式追踪 Handler（全局路由，最先挂载）。
 * <p>
 * 每个 HTTP 请求创建一条 SERVER Span（根或继承上游 traceparent），
 * 并同步 traceId/spanId 到 MDC，保证请求处理期间的日志与 Jaeger 链路一致；
 * 响应结束 / 异常时结束 Span。
 * <p>
 * <b>链路完整性</b>：HTTP 入口 Span 设为当前 OTel Context 后，
 * 同一线程内的出站 gRPC 调用经 {@code TracingInterceptor} 创建 CLIENT Span
 * 并自动注入 trace headers，形成 HTTP → account → game 的完整链路。
 * <p>
 * <b>虚拟线程注意</b>：本 Verticle 以 VIRTUAL_THREAD 模型部署，请求经过异步点
 * （如 BodyHandler 读 body）后续体会被派发到新虚拟线程，thread-local 的 MDC / OTel Context
 * 不会跟随。因此入口 Span 创建后会经 {@link HttpTraceContext#attach} 存入 RoutingContext，
 * 业务 handler 需用 {@link HttpTraceContext#traced} 包装以恢复追踪上下文。
 * <p>
 * OTel 未启用（tracing.enabled=false）时为 noop，直接放行。
 *
 * @author playmore
 */
@Log4j2
public class TracingRouteHandler implements Handler<RoutingContext> {

    /**
     * 不创建 Span 的路径（健康检查类高频低价值请求，避免刷爆 Jaeger）
     */
    private static final String HEALTH_PATH_SUFFIX = "/health";

    /**
     * 从 HTTP 请求头提取 W3C TraceContext（traceparent）的 getter
     */
    private static final TextMapGetter<HttpServerRequest> HEADER_GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(HttpServerRequest request) {
            return request.headers().names();
        }

        @Override
        public String get(HttpServerRequest request, String key) {
            return request.getHeader(key);
        }
    };

    @Override
    public void handle(RoutingContext ctx) {
        // OTel 未启用或健康检查请求：直接放行（不创建 Span）
        if (!OTelInitializer.isEnabled() || skipTracing(ctx)) {
            ctx.next();
            return;
        }
        try {
            handleWithSpan(ctx);
        } catch (Exception e) {
            // 追踪失败不影响业务
            log.error("HTTP 入口创建追踪 Span 失败: {}", e.getMessage(), e);
            ctx.next();
        }
    }

    private boolean skipTracing(RoutingContext ctx) {
        String path = ctx.normalizedPath();
        return path == null || path.endsWith(HEALTH_PATH_SUFFIX);
    }

    private void handleWithSpan(RoutingContext ctx) {
        HttpServerRequest request = ctx.request();

        // 1. 尝试从请求头恢复上游链路（W3C traceparent），无则自动成为 root trace
        Context parent = OTelInitializer.getOpenTelemetry().getPropagators()
                .getTextMapPropagator()
                .extract(Context.current(), request, HEADER_GETTER);

        // 2. 创建 SERVER Span
        Tracer tracer = OTelInitializer.getTracer();
        Span span = tracer.spanBuilder(request.method().name() + " " + ctx.normalizedPath())
                .setSpanKind(SpanKind.SERVER)
                .setParent(parent)
                .setAttribute("http.method", request.method().name())
                .setAttribute("http.url", request.uri())
                .setAttribute("http.target", ctx.normalizedPath())
                .setAttribute("net.peer.ip", request.remoteAddress() != null
                        ? String.valueOf(request.remoteAddress().host()) : "")
                .startSpan();

        // 3. 设为当前 Context 并同步 traceId/spanId 到 MDC（日志与 Jaeger 一致）
        Scope scope = span.makeCurrent();
        OTelInitializer.syncMdcFromContext();
        // 3.1 存入请求上下文：虚拟线程模型下后续 handler 可能运行在其他虚拟线程，
        //     业务 handler 经 HttpTraceContext.traced 恢复（见类注释）
        HttpTraceContext.attach(ctx);

        // 4. 响应结束 / 异常时结束 Span
        boolean[] ended = {false};
        ctx.response().endHandler(v -> {
            synchronized (ended) {
                if (ended[0]) {
                    return;
                }
                ended[0] = true;
            }
            int status = ctx.response().getStatusCode();
            span.setAttribute("http.status_code", status);
            if (status >= 500) {
                span.setStatus(StatusCode.ERROR, "HTTP " + status);
            } else {
                span.setStatus(StatusCode.OK);
            }
            span.end();
        });
        ctx.response().exceptionHandler(t -> {
            synchronized (ended) {
                if (ended[0]) {
                    return;
                }
                ended[0] = true;
            }
            span.setStatus(StatusCode.ERROR, t.getMessage());
            span.recordException(t);
            span.end();
        });

        // 5. 放行后续 handler；返回后立即关闭 Scope 并清空本线程 MDC，
        //    防止串扰。下游线程的 MDC 由 HttpTraceContext.traced 从 ctx 恢复
        try {
            ctx.next();
        } finally {
            scope.close();
            ThreadContext.clearMap();
        }
    }
}
