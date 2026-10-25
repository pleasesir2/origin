package org.playmore.common.transport.grpc.provider;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.vertx.core.Future;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.common.ServiceMethod;
import io.vertx.grpc.common.ServiceName;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.GrpcServerResponse;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.lock.LockContexts;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.TracingMetric;
import org.playmore.common.transport.grpc.GrpcServiceBinding;
import org.playmore.common.transport.grpc.tracing.OTelInitializer;
import org.playmore.common.transport.lock.LockContextRuntime;
import org.playmore.common.transport.proto.EmptyResponse;
import org.playmore.common.transport.util.EnvelopeBodyLog;
import org.playmore.common.util.MdcUtil;

import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * 类型化 Provider 公共承接内核（doc/refactor/48 §5）。
 * <p>
 * 由生成物 {@code Rpc*ServiceGrpcService.bind(impl)} 在启动期调用
 * {@link #bind(ServiceName, ServiceMethod, ReplyMode, Function)}，把契约实现的
 * <b>直接方法引用</b>装配成逐方法 {@link GrpcServiceBinding.MethodBinding}：
 * 热路径经方法引用直调契约实现，零反射。
 * <p>
 * 本内核统一承载两类回包契约：
 * <ul>
 *   <li>{@link ReplyMode#ACK_ONLY}（cast / fire-and-forget）：立即 ACK ——
 *       业务返回 null Future 或抛业务异常都只记日志、补 {@link EmptyResponse}
 *       （防调用方 hang）；<b>例外</b>：{@link RpcRejectedException}（本进程未接受该请求，
 *       如虚拟执行域过载 / 停机中的立即拒绝）以 {@code UNAVAILABLE} 终止，
 *       与「已接受」显式区分（doc/48 §6.5.2）；</li>
 *   <li>{@link ReplyMode#REQUIRED}（call / request-reply）：Future 完成即回包、
 *       失败按状态码终止（{@link RpcStatusException} 取自带状态，其余兜底
 *       {@code INTERNAL}）；返回 null Future 属编程错误，记日志并以
 *       {@code INTERNAL} 终止。</li>
 * </ul>
 * <p>
 * trace（与 {@code ProviderFutureProxyFactory} 同一套语义）：W3C 优先 + 兼容期旧
 * header 双读；SERVER Span 生命周期覆盖回包写入完成；serverContext 存 Vert.x
 * context local 供业务兜底；收发包日志在捕获的 serverContext 上短暂激活
 * （MDC 对齐 trace_id/span_id + roleId），激活结束恢复。
 * <p>
 * gRPC 网络 I/O（收包、解码、trace 提取、响应编码、{@code response.end}）固定运行在
 * Vert.x EventLoop；契约方法默认在 EventLoop 上直调（doc/refactor/47 裁决：跳转决策
 * 在业务 Provider，不在本内核）。
 *
 * @author playmore
 */
public final class GrpcProviderCallRuntime {

    private static final Logger log = LogManager.getLogger(GrpcProviderCallRuntime.class);

    /** Vert.x context local：当前调用的 traceId（与 ProviderFutureProxyFactory 共用键） */
    public static final String ACTOR_TRACE_ID_KEY = ProviderFutureProxyFactory.ACTOR_TRACE_ID_KEY;
    /** Vert.x context local：当前调用的 OTel Context（与 ProviderFutureProxyFactory 共用键） */
    public static final String ACTOR_OTEL_CONTEXT_KEY = ProviderFutureProxyFactory.ACTOR_OTEL_CONTEXT_KEY;

    private GrpcProviderCallRuntime() {
    }

    /**
     * 请求日志的 cmd 标注：经 {@link org.playmore.common.transport.util.CmdPeek#cmdIdOf}
     * 零反射提取 {@code cmd_id} 并转可读协议名。
     * <p>
     * 通用归并通道（{@code Call}/{@code Cast}）下 {@code method.fullMethodName()} 全部同名，
     * 真正区分业务协议的是信封里的 {@code cmd_id}——与调用侧 {@code [grpc-out]} 的
     * {@code cmd=} 标签对齐，双侧日志可按 cmd 对账。
     */
    private static String cmdTag(Object proto) {
        int cmdId = org.playmore.common.transport.util.CmdPeek.cmdIdOf(proto);
        return cmdId != 0 ? org.playmore.common.protocol.ProtocolNames.tag(cmdId) : "-";
    }

    /**
     * 回包契约模式。
     */
    public enum ReplyMode {
        /** fire-and-forget（cast）：立即 ACK，业务失败只记日志不回传；未准入以 UNAVAILABLE 终止 */
        ACK_ONLY,
        /** request/reply（call）：Future 完成即应答，失败按状态码终止 */
        REQUIRED
    }

    /**
     * 装配单个方法的类型化绑定（启动期一次，生成物 {@code bind(impl)} 调用）。
     *
     * @param serviceName 服务名（trace 属性用）
     * @param method      ServiceMethod 常量（生成物字段）
     * @param mode        回包契约模式
     * @param handler     契约实现的方法引用（如 {@code service::call}）
     * @param <Req>       请求消息类型
     * @param <Resp>      响应消息类型
     * @return 逐方法绑定（热路径零反射直调）
     */
    public static <Req, Resp> GrpcServiceBinding.MethodBinding<Req, Resp> bind(
            ServiceName serviceName, ServiceMethod<Req, Resp> method, ReplyMode mode,
            Function<Req, Future<Resp>> handler) {
        return new GrpcServiceBinding.MethodBinding<>(method,
                request -> handle(serviceName, method, mode, handler, request));
    }

    /**
     * 入口 handler：提取上游链路后委托契约方法（trace 语义同 ProviderFutureProxyFactory）。
     */
    private static <Req, Resp> void handle(ServiceName serviceName, ServiceMethod<Req, Resp> method,
                                           ReplyMode mode, Function<Req, Future<Resp>> handler,
                                           GrpcServerRequest<Req, Resp> request) {
        Span serverSpan = null;
        try {
            MultiMap headers = request.headers();
            Context serverContext = extractContext(headers, serviceName.fullyQualifiedName());

            if (OTelInitializer.isEnabled()) {
                if (!Span.fromContext(serverContext).getSpanContext().isValid()) {
                    // 断链诊断：入站提不到任何上游链路（无 traceparent 且无旧 header），
                    // SERVER Span 成新 root——非零时逐段排查上游出站注入是否失效
                    MetricsManager.increment(TracingMetric.INBOUND_ROOT_SPAN_CREATED,
                            "service", serviceName.fullyQualifiedName());
                }
                SpanBuilder builder = OTelInitializer.getTracer()
                        .spanBuilder(method.fullMethodName())
                        .setSpanKind(SpanKind.SERVER)
                        .setAttribute("rpc.system", "grpc")
                        .setAttribute("rpc.service", serviceName.fullyQualifiedName())
                        .setAttribute("rpc.method", method.methodName());
                if (Span.fromContext(serverContext).getSpanContext().isValid()) {
                    builder.setParent(serverContext);
                }
                serverSpan = builder.startSpan();
                serverContext = serverContext.with(serverSpan);
            }

            io.vertx.core.Context vertxContext = Vertx.currentContext();
            if (vertxContext != null) {
                vertxContext.put(ACTOR_OTEL_CONTEXT_KEY, serverContext);
                SpanContext spanContext = Span.fromContext(serverContext).getSpanContext();
                // traceId 可能为 null（Vert.x context 底层 ConcurrentHashMap 不接受 null value）
                String traceId = spanContext.isValid()
                        ? spanContext.getTraceId()
                        : legacyTraceIdOrNull(headers);
                if (traceId != null) {
                    vertxContext.put(ACTOR_TRACE_ID_KEY, traceId);
                }
            }

            Context finalServerContext = serverContext;
            Span finalServerSpan = serverSpan;
            request.handler(message -> {
                // 入站明细恢复 INFO：Jaeger 非全量采样，各服务日志必须自证
                // 「请求已到达」与到达时刻；与调用方 [grpc-out] 发出请求的时间戳
                // 对账可切分网络/排队耗时，与下方 [grpc-in] 回包日志（含处理耗时）
                // 组成服务端 in/out 全量对
                if (log.isInfoEnabled()) {
                    try (Scope ignored = OTelInitializer.activate(finalServerContext)) {
                        applyBusinessMdc(finalServerContext, headers);
                        // 去重策略（用户裁决）：请求体明细由业务层 [cs-in] 唯一打印，
                        // 传输层 INFO 只留元数据，体降 DEBUG（EnvelopeBodyLog 反解）。
                        // cmd=：归并通道下 method 全部同名（Call/Cast），按信封 cmd_id 区分业务协议
                        log.info("[grpc-in] 收到请求: method={}, cmd={}", method.fullMethodName(), cmdTag(message));
                    }
                }
                if (log.isDebugEnabled()) {
                    try (Scope ignored = OTelInitializer.activate(finalServerContext)) {
                        applyBusinessMdc(finalServerContext, headers);
                        log.debug("[grpc-in] 请求体: method={}, req={}",
                                method.fullMethodName(), EnvelopeBodyLog.safeLog(message));
                    }
                }
                invoke(method, mode, handler, request, message, finalServerContext, finalServerSpan, headers);
            });
        } catch (Exception e) {
            log.error("[DEBUG] gRPC handler 入口异常: method={}", method.fullMethodName(), e);
            endServerSpan(serverSpan, e);
            throw e;
        }
    }

    /**
     * 调用契约方法引用并应用回包契约（按 {@link ReplyMode} 分派）。
     */
    private static <Req, Resp> void invoke(ServiceMethod<Req, Resp> method, ReplyMode mode,
                                           Function<Req, Future<Resp>> handler,
                                           GrpcServerRequest<Req, Resp> request, Req message,
                                           Context serverContext, Span serverSpan, MultiMap headers) {
        long startNanos = System.nanoTime();
        String fullMethod = method.fullMethodName();
        GrpcServerResponse<Req, Resp> response = request.response();
        LockPropagation inbound = LockContextRuntime.current().verifyInbound(headers);
        Future<Resp> future;
        // lineage 与 lock context 同点激活：回环请求（A→B→A）凭传播身份命中重入快路径
        try (Scope ignored = OTelInitializer.activate(serverContext);
             AutoCloseable lockScope = LockContexts.open(inbound);
             AutoCloseable lineageScope = LockContextRuntime.current().activateInboundLineage(inbound)) {
            applyBusinessMdc(serverContext, headers);
            future = handler.apply(message);
        } catch (RpcRejectedException rejected) {
            // 本进程未接受该请求（执行域过载 / 停机 drain）：与「已接受」显式区分，
            // UNAVAILABLE 终止让调用方可感知、可重试（doc/48 §6.5.2）
            long costMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            try (Scope ignored = OTelInitializer.activate(serverContext)) {
                log.warn("[grpc-in] 请求未准入: method={}, reason={}, 耗时={}ms",
                        fullMethod, rejected.reason(), costMs);
            }
            failResponse(response, new RpcStatusException(GrpcStatus.UNAVAILABLE,
                    "rejected: " + rejected.reason()), serverSpan, serverContext, headers);
            return;
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            long costMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            try (Scope ignored = OTelInitializer.activate(serverContext)) {
                applyBusinessMdc(serverContext, headers);
                log.error("Provider [{}] 处理异常: 耗时={}ms", fullMethod, costMs, cause);
            }
            if (mode == ReplyMode.ACK_ONLY) {
                // ACK_ONLY 业务异常：只记日志不回传，补 EmptyResponse（防调用方 hang）
                endEmpty(response, fullMethod, costMs, serverContext, headers, serverSpan, cause);
            } else {
                failResponse(response, cause, serverSpan, serverContext, headers);
            }
            return;
        }

        if (future != null) {
            future.onComplete(ar -> {
                long costMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                if (ar.succeeded()) {
                    response.end(ar.result()).onComplete(sent -> {
                        if (log.isInfoEnabled()) {
                            try (Scope ignored = OTelInitializer.activate(serverContext)) {
                                applyBusinessMdc(serverContext, headers);
                                // 回包 INFO 只留元数据；resp 体降 DEBUG（业务层 [cs-out]
                                // 是下行明细唯一打印点），开关关闭时 safeLog 零执行。
                                // cmd=：与收到请求的 cmd 标签对齐，双侧 in/out 按 cmd 对账
                                log.info("[grpc-in] 回包: method={}, cmd={}, status={}, 耗时={}ms",
                                        fullMethod, cmdTag(ar.result()),
                                        sent.succeeded() ? "OK" : "WRITE_FAIL", costMs);
                            }
                        }
                        if (log.isDebugEnabled()) {
                            try (Scope ignored = OTelInitializer.activate(serverContext)) {
                                applyBusinessMdc(serverContext, headers);
                                log.debug("[grpc-in] 回包体: method={}, resp={}",
                                        fullMethod, EnvelopeBodyLog.safeLog(ar.result()));
                            }
                        }
                        endServerSpan(serverSpan, sent.failed() ? sent.cause() : null);
                    });
                } else if (mode == ReplyMode.ACK_ONLY) {
                    // 已接受后的异步失败：ACK 语义不变，只记日志
                    try (Scope ignored = OTelInitializer.activate(serverContext)) {
                        applyBusinessMdc(serverContext, headers);
                        log.warn("[grpc-in] ACK_ONLY 方法异步失败（已 ACK，仅观测）: method={}, 耗时={}ms, error={}",
                                fullMethod, costMs, ar.cause().toString());
                    }
                    endEmpty(response, fullMethod, costMs, serverContext, headers, serverSpan, ar.cause());
                } else {
                    try (Scope ignored = OTelInitializer.activate(serverContext)) {
                        applyBusinessMdc(serverContext, headers);
                        log.warn("[grpc-in] 回包失败: method={}, 耗时={}ms, error={}",
                                fullMethod, costMs, ar.cause().toString());
                    }
                    failResponse(response, ar.cause(), serverSpan, serverContext, headers);
                }
            });
        } else if (mode == ReplyMode.ACK_ONLY) {
            // fire-and-forget：业务返回 null Future，自动补 EmptyResponse
            long costMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            endEmpty(response, fullMethod, costMs, serverContext, headers, serverSpan, null);
        } else {
            long costMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            try (Scope ignored = OTelInitializer.activate(serverContext)) {
                log.error("Provider [{}] 返回 null Future（非 EmptyResponse 方法必须返回 Future）", fullMethod);
            }
            failResponse(response, new RpcStatusException(GrpcStatus.INTERNAL, "provider returned null future"),
                    serverSpan, serverContext, headers);
        }
    }

    /**
     * 兼容期旧 header 的 traceId（可能为 null，不生成新值）
     */
    private static String legacyTraceIdOrNull(MultiMap headers) {
        String traceId = headers.get(OTelInitializer.LEGACY_TRACE_ID_HEADER);
        return traceId != null && !traceId.isEmpty() ? traceId : null;
    }

    /**
     * serverContext 激活后补充业务 MDC（roleId + 无 Span 时旧 header traceId 兜底）
     */
    private static void applyBusinessMdc(Context serverContext, MultiMap headers) {
        String roleId = headers.get(OTelInitializer.ROLE_ID_HEADER);
        if (roleId != null && !roleId.isEmpty()) {
            MdcUtil.putRoleId(roleId);
        }
        if (!Span.fromContext(serverContext).getSpanContext().isValid()) {
            String legacyTraceId = legacyTraceIdOrNull(headers);
            if (legacyTraceId != null) {
                MdcUtil.putTraceId(legacyTraceId);
            }
        }
    }

    /**
     * 从请求 metadata 提取上游 OTel Context（W3C 优先 + 旧 header 兜底）
     */
    private static Context extractContext(MultiMap headers, String serviceName) {
        Context extracted = OTelInitializer.propagator()
                .extract(Context.current(), headers, OTelInitializer.MULTIMAP_GETTER);
        if (Span.fromContext(extracted).getSpanContext().isValid()) {
            return extracted;
        }
        String traceId = headers.get(OTelInitializer.LEGACY_TRACE_ID_HEADER);
        String spanId = headers.get(OTelInitializer.LEGACY_SPAN_ID_HEADER);
        if (traceId != null && traceId.length() == 32 && spanId != null && spanId.length() == 16) {
            SpanContext remoteParent = SpanContext.createFromRemoteParent(
                    traceId, spanId, TraceFlags.getSampled(), TraceState.getDefault());
            if (remoteParent.isValid()) {
                MetricsManager.increment(TracingMetric.LEGACY_HEADER_FALLBACK, "service", serviceName);
                return Context.current().with(Span.wrap(remoteParent));
            }
        }
        return extracted;
    }

    /**
     * 4.5 错误回包：{@code status + statusMessage + end}。
     * statusMessage 只携带异常类名 + 消息首行，避免堆栈外泄。
     */
    private static void failResponse(GrpcServerResponse<?, ?> response, Throwable cause,
                                     Span serverSpan, Context serverContext, MultiMap headers) {
        GrpcStatus status = cause instanceof RpcStatusException statusError
                ? statusError.status() : GrpcStatus.INTERNAL;
        String message = cause.getClass().getSimpleName() + ": " + String.valueOf(cause.getMessage()).lines()
                .findFirst().orElse("");
        try {
            response.status(status).statusMessage(message);
            response.end().onComplete(sent -> {
                try (Scope ignored = OTelInitializer.activate(serverContext)) {
                    if (sent.failed()) {
                        log.warn("[grpc-in] 错误回包写入失败: status={}, error={}", status, sent.cause().toString());
                    }
                }
                endServerSpan(serverSpan, sent.failed() ? sent.cause() : cause);
            });
        } catch (Exception e) {
            try (Scope ignored = OTelInitializer.activate(serverContext)) {
                log.warn("[grpc-in] 错误回包异常: status={}, error={}", status, e.toString());
            }
            endServerSpan(serverSpan, e);
        }
    }

    /**
     * 结束入站 SERVER span（幂等保护交给 OTel SDK）
     */
    private static void endServerSpan(Span span, Throwable error) {
        if (span == null) {
            return;
        }
        if (error != null) {
            span.setStatus(StatusCode.ERROR, String.valueOf(error.getMessage()));
            span.recordException(error);
        }
        span.end();
    }

    @SuppressWarnings("unchecked")
    private static <Req, Resp> void endEmpty(GrpcServerResponse<Req, Resp> response, String fullMethod,
                                             long costMs, Context serverContext, MultiMap headers,
                                             Span serverSpan, Throwable error) {
        response.end((Resp) EmptyResponse.getDefaultInstance())
                .onComplete(sent -> {
                    // cast 空回执（每秒可达数十条）保持 debug 控日志量：req 体已由
                    // 调用方 [grpc-out] 发出请求打印、caller 侧总耗时由调用方
                    // [grpc-out] 收到回执 INFO 覆盖，ACK 无 resp 体，无独占观测价值
                    if (log.isDebugEnabled()) {
                        try (Scope ignored = OTelInitializer.activate(serverContext)) {
                            applyBusinessMdc(serverContext, headers);
                            log.debug("[grpc-in] 空回执 ACK: method={}, status={}, 耗时={}ms",
                                    fullMethod, sent.succeeded() ? "OK" : "WRITE_FAIL", costMs);
                        }
                    }
                    endServerSpan(serverSpan, sent.failed() ? sent.cause() : error);
                });
    }
}
