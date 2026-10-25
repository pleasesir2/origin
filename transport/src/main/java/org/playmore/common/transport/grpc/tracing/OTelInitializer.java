package org.playmore.common.transport.grpc.tracing;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.*;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.context.propagation.TextMapSetter;
import io.vertx.core.MultiMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.playmore.common.util.MdcUtil;

import java.util.Collections;
import java.util.Map;

/**
 * OpenTelemetry 门面（全局单例，纯 API，不持有 SDK）
 * <p>
 * <b>SDK 单所有者原则</b>：SDK（TracerProvider / Sampler / BatchSpanProcessor / OTLP Exporter）
 * 由启动期 {@code -javaagent} 加载的 OpenTelemetry Java Agent 作为唯一所有者提供，
 * 应用代码只从 {@link GlobalOpenTelemetry} 获取 Tracer 与 Propagator：
 * <ul>
 *   <li>本类不再执行 {@code OpenTelemetrySdk.builder()}，不再创建 Exporter；</li>
 *   <li>未加载 Agent（或 {@code OTEL_SDK_DISABLED=true}）时，{@link GlobalOpenTelemetry}
 *       为 noop 实现，所有自定义埋点自然退化为 noop，不影响业务；</li>
 *   <li>配置全部走标准 {@code OTEL_*} 环境变量（service name / OTLP endpoint / sampler 等），
 *       不再从 HOCON 读取。</li>
 * </ul>
 * <p>
 * <b>上下文唯一真相源</b>（文档 §5.3）：OTel Context / SpanContext 优先，日志 MDC
 * trace_id / span_id 只是从 Span 派生的视图。没有有效 Span 时 MDC 保持为空，
 * 不再生成「后端永远查不到」的伪 traceId。
 * <p>
 * 兼容期 gRPC 旧传播头（双读双写迁移窗口，见文档 §7.5）：
 * {@link #LEGACY_TRACE_ID_HEADER} / {@link #LEGACY_SPAN_ID_HEADER}。
 *
 * @author zhangpeng
 */
public final class OTelInitializer {

    private static final Logger log = LogManager.getLogger(OTelInitializer.class);

    /**
     * 仪表化范围名称（用于标识 Span 来源）
     */
    private static final String INSTRUMENTATION_NAME = "playmore-rpc";

    /**
     * SDK 探测 span 名（一次性、低基数，仅用于判断 GlobalOpenTelemetry 是否挂了真 SDK）
     */
    private static final String PROBE_SPAN_NAME = "otel.sdk.probe";

    // ==================== 兼容期 gRPC 旧传播头（W3C traceparent 优先，缺失时兜底） ====================

    /**
     * 旧 gRPC trace 传播头（迁移期双写，全服升级后删除）
     */
    public static final String LEGACY_TRACE_ID_HEADER = "x-trace-id";
    /**
     * 旧 gRPC span 传播头（迁移期双写，全服升级后删除）
     */
    public static final String LEGACY_SPAN_ID_HEADER = "x-span-id";
    /**
     * roleId 业务元数据头（不属于追踪协议，不进 Baggage）
     */
    public static final String ROLE_ID_HEADER = "x-role-id";

    // ==================== Vert.x MultiMap 传播适配器（gRPC headers / EventBus headers 共用） ====================

    /**
     * EventBus / gRPC MultiMap 的 W3C 传播提取器（消费端恢复上游链路用）。
     * 本项目的 OTel 版本中 TextMapGetter 有 get/keys 两个抽象方法，不能用 lambda。
     */
    public static final TextMapGetter<MultiMap> MULTIMAP_GETTER = new TextMapGetter<>() {
        @Override
        public String get(MultiMap carrier, String key) {
            return carrier != null ? carrier.get(key) : null;
        }

        @Override
        public Iterable<String> keys(MultiMap carrier) {
            return carrier != null ? carrier.names() : Collections.emptySet();
        }
    };

    /**
     * EventBus / gRPC MultiMap 的 W3C 传播注入器
     */
    public static final TextMapSetter<MultiMap> MULTIMAP_SETTER = (carrier, key, values) -> {
        if (carrier != null) {
            carrier.set(key, values);
        }
    };

    /**
     * SDK 是否已由 Agent 安装（懒探测缓存；null 表示未探测）
     */
    private static volatile Boolean sdkInstalled;

    private OTelInitializer() {
    }

    // ==================== 基础门面 ====================

    /**
     * 获取全局 Tracer 实例
     * <p>
     * SDK 由 Java Agent 提供；未加载 Agent 时返回 noop Tracer（零开销）。
     */
    public static Tracer getTracer() {
        return GlobalOpenTelemetry.get().getTracer(INSTRUMENTATION_NAME);
    }

    /**
     * 获取全局 OpenTelemetry 实例（含 Agent 配置的 Propagator 组合）
     */
    public static OpenTelemetry getOpenTelemetry() {
        return GlobalOpenTelemetry.get();
    }

    /**
     * 全局文本传播器（W3C traceparent / tracestate，由 Agent 统一配置）
     */
    public static TextMapPropagator propagator() {
        return GlobalOpenTelemetry.get().getPropagators().getTextMapPropagator();
    }

    /**
     * 是否已安装真实 SDK（即 OTel Java Agent 已加载且未禁用）
     * <p>
     * 探测方式：noop TracerProvider 创建的 Span 其 SpanContext 无效；
     * SDK 创建的 root Span 即使未采样 SpanContext 也有效。
     */
    public static boolean isEnabled() {
        Boolean cached = sdkInstalled;
        if (cached == null) {
            cached = probeSdk();
            sdkInstalled = cached;
        }
        return cached;
    }

    private static boolean probeSdk() {
        try {
            Span probe = getTracer().spanBuilder(PROBE_SPAN_NAME).startSpan();
            boolean installed = probe.getSpanContext().isValid();
            probe.end();
            return installed;
        } catch (Exception e) {
            return false;
        }
    }

    // ==================== Context 捕获 / MDC 桥接 ====================

    /**
     * 捕获当前 OTel Context 快照（当前 Span 有效时返回 {@link Context#current()}，否则 null）
     * <p>
     * 用于 Disruptor Task 等跨线程异步边界：发布时捕获、消费时恢复、结束后清空引用。
     */
    public static Context captureCurrentContext() {
        Context current = Context.current();
        return Span.fromContext(current).getSpanContext().isValid() ? current : null;
    }

    /**
     * 从当前 OTel Context 同步 traceId/spanId 到日志 MDC
     * <p>
     * 存在有效 Span 时确保日志输出的 traceId 与追踪后端完全一致；
     * 无有效 Span 时不做任何操作（MDC 保持为空，不生成伪 traceId）。
     */
    public static void syncMdcFromContext() {
        syncMdcFromContext(Context.current());
    }

    /**
     * 从指定 OTel Context 同步 traceId/spanId 到日志 MDC
     */
    public static void syncMdcFromContext(Context otelContext) {
        SpanContext spanContext = Span.fromContext(otelContext).getSpanContext();
        if (spanContext.isValid()) {
            MdcUtil.putTraceId(spanContext.getTraceId());
            MdcUtil.putSpanId(spanContext.getSpanId());
        }
    }

    /**
     * 短暂激活指定 OTel Context 并同步 MDC，返回组合 Scope：
     * close 时恢复 OTel Context 与入口前的 MDC 快照（见文档 §11.2 作用域管理）。
     * <p>
     * 用于异步回调（gRPC 收发包日志、回包 Future 等）中的日志对齐：
     * <pre>{@code
     * try (Scope s = OTelInitializer.activate(callContext)) {
     *     log.info("[grpc-out] 发出请求 ...");   // trace_id / span_id 已对齐
     * }                                        // 恢复此前 MDC，不污染线程
     * }</pre>
     *
     * @param otelContext 要激活的上下文（null 时返回 noop Scope）
     */
    public static Scope activate(Context otelContext) {
        if (otelContext == null) {
            return () -> {
            };
        }
        Map<String, String> previousMdc = ThreadContext.getImmutableContext();
        Scope otelScope = otelContext.makeCurrent();
        syncMdcFromContext(otelContext);
        return () -> {
            try {
                otelScope.close();
            } finally {
                restoreMdc(previousMdc);
            }
        };
    }

    /**
     * 恢复 MDC 快照（进入时保存原值 → 业务结束恢复原值，不清除无关字段之外的内容）
     */
    public static void restoreMdc(Map<String, String> previousMdc) {
        ThreadContext.clearMap();
        if (previousMdc != null && !previousMdc.isEmpty()) {
            ThreadContext.putAll(previousMdc);
        }
    }

    // ==================== 入口 root trace（Timer 等无上游业务入口） ====================

    /**
     * 为无上游上下文的业务入口（低频关键定时器、周期任务）开启一条 root trace：
     * <ol>
     *   <li>SDK 已安装时创建 root Span 并 makeCurrent，同步真实 traceId/spanId 到 MDC，
     *       作用域内的出站 RPC（gRPC 拦截器 / EventBus headers）自动继承该链路；</li>
     *   <li>SDK 未安装时不生成伪 traceId（MDC 保持为空，仅日志无 trace 关联）；</li>
     *   <li>{@code close()} 时结束 Span 并恢复入口前的 MDC（防止线程复用串扰）。</li>
     * </ol>
     * 用法：{@code try (OTelInitializer.TraceScope ignored = OTelInitializer.beginRootTrace("timer.xxx")) { ... }}
     *
     * @param spanName Span 名称（必须低基数稳定名，如 {@code timer.data_backup.tick}）
     * @return 自动关闭的追踪作用域
     */
    public static TraceScope beginRootTrace(String spanName) {
        return beginRootTrace(spanName, null, null);
    }

    /**
     * 开启 root trace 并附带一个受控属性（如 {@code timer.instance_id=1001}，
     * 实例 ID 只进属性、绝不拼入 Span 名，见文档 §10.2）。
     */
    public static TraceScope beginRootTrace(String spanName, String attributeKey, Object attributeValue) {
        Map<String, String> previousMdc = ThreadContext.getImmutableContext();
        if (isEnabled()) {
            try {
                SpanBuilder builder = getTracer().spanBuilder(spanName)
                        .setSpanKind(SpanKind.INTERNAL);
                if (attributeKey != null && attributeValue != null) {
                    builder.setAttribute(attributeKey, String.valueOf(attributeValue));
                }
                Span span = builder.startSpan();
                Scope otelScope = span.makeCurrent();
                syncMdcFromContext();
                return new TraceScope(span, otelScope, previousMdc);
            } catch (Exception e) {
                // 追踪失败不影响业务，降级为无 Span
                log.warn("创建 root trace 失败（已降级为无追踪）: {}, e: {}", spanName, e.toString());
            }
        }
        return new TraceScope(null, null, previousMdc);
    }

    /**
     * 入口追踪作用域（配合 try-with-resources 使用）。
     * <p>
     * close 语义：结束 Span → 关闭 OTel Scope → 恢复入口前的 MDC 快照。
     * 定时器回调线程被 Vert.x 复用，不恢复会污染下一次回调的日志上下文。
     */
    public static final class TraceScope implements AutoCloseable {
        private final Span span;
        private final Scope otelScope;
        private final Map<String, String> previousMdc;
        private boolean closed;

        private TraceScope(Span span, Scope otelScope, Map<String, String> previousMdc) {
            this.span = span;
            this.otelScope = otelScope;
            this.previousMdc = previousMdc;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            try {
                if (span != null) {
                    span.end();
                }
            } finally {
                if (otelScope != null) {
                    otelScope.close();
                }
                restoreMdc(previousMdc);
            }
        }
    }
}
