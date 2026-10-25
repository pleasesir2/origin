package org.playmore.common.transport.grpc.tracing;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.vertx.core.MultiMap;
import org.apache.logging.log4j.ThreadContext;
import org.playmore.common.lock.LockContexts;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.lock.LockScopeSnapshot;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.TracingMetric;
import org.playmore.common.transport.grpc.provider.ProviderFutureProxyFactory;
import org.playmore.common.transport.lock.LockContextHeaders;
import org.playmore.common.transport.lock.LockContextRuntime;
import org.playmore.common.transport.lock.LockScopeHintCodec;
import org.playmore.common.util.MdcUtil;

import java.util.Map;
import java.util.concurrent.Callable;

/**
 * 跨线程 / 异步边界的链路上下文统一快照（全项目唯一原语）
 * <p>
 * ThreadLocal 语义的 OTel Context 与日志 MDC 不会自动跟随异步边界（虚拟线程池、
 * Disruptor、EventBus 消费线程等）。各边界统一用本快照完成
 * 「捕获 → 传递 → 恢复 → 精确还原」四步，替代此前散落在执行域 / Disruptor /
 * EventBus 消费侧的三套独立实现（见 doc/refactor/opentelemetry-tracing-unification-plan.md）。
 * <p>
 * 用法：
 * <pre>{@code
 * ContextSnapshot snapshot = ContextSnapshot.capture();       // 发布线程捕获
 * executor.execute(() -> snapshot.run(() -> doWork()));        // 消费线程恢复执行
 * }</pre>
 * <p>
 * <b>性能约定</b>（无有效链路时热路径近零成本）：
 * <ul>
 *   <li>当前无有效 Span 且无兜底 traceId 时 {@link #capture()} 返回 {@link #noop()}
 *       静态单例（零分配）；</li>
 *   <li>有效链路的快照即「一次 {@link Context} 不可变引用 + MDC 不可变视图」，无深拷贝；</li>
 *   <li>noop 快照的 {@link #run}/{@link #call} 直接透传任务体，无 scope 进出开销。</li>
 * </ul>
 * <b>兼容期语义</b>：未加载 OTel Agent（或上游只传旧 {@code x-trace-id}）时，
 * 快照退化为「仅 traceId」——只保证日志关联，不产生追踪后端查不到的伪 ID。
 *
 * @param otelContext      捕获时刻的完整 OTel Context（含 Span；无有效链路时为 null）
 * @param traceId          日志兜底 traceId（无有效 Span 且无旧 header 时为 null）
 * @param mdc              捕获时刻的日志 MDC 不可变视图（恢复时整表复原，防消费线程串扰）
 * @param lockPropagation  捕获时刻的 lock context（无 scope 时为 null）
 * @author zhangpeng
 */
public record ContextSnapshot(Context otelContext, String traceId, Map<String, String> mdc,
                              LockPropagation lockPropagation) {

    /** 无链路快照单例（捕获点无有效 Span 且无兜底 traceId、无 lock 时返回，零分配） */
    private static final ContextSnapshot NOOP = new ContextSnapshot(null, null, Map.of(), null);

    /** 无有效链路时的快照单例（{@link #run} / {@link #call} 直通，无 scope 开销） */
    public static ContextSnapshot noop() {
        return NOOP;
    }

    /**
     * 捕获当前线程的链路上下文。
     * <p>
     * 查找顺序（补齐 Vert.x EventLoop 上的盲区）：
     * <ol>
     *   <li>{@code Context.current()}（ThreadLocal，已激活的调用现场）；</li>
     *   <li>Vert.x context local（gRPC Provider 入站存入的 serverContext ——
     *       EventLoop 上从不做 makeCurrent，不兜底则出站调用全部断链成根）；</li>
     *   <li>MDC traceId 兜底（仅日志关联，兼容未加载 Agent 的旧链路）。</li>
     * </ol>
     */
    public static ContextSnapshot capture() {
        Context current = Context.current();
        if (!Span.fromContext(current).getSpanContext().isValid()) {
            Context contextLocal = ProviderFutureProxyFactory.currentOtelContext();
            if (contextLocal != null) {
                current = contextLocal;
            }
        }
        SpanContext spanContext = Span.fromContext(current).getSpanContext();
        LockPropagation lock = LockContexts.current();
        if (spanContext.isValid()) {
            return new ContextSnapshot(current, spanContext.getTraceId(),
                    ThreadContext.getImmutableContext(), lock);
        }
        String legacyTraceId = MdcUtil.currentTraceId();
        if (legacyTraceId != null && !legacyTraceId.isEmpty()) {
            return new ContextSnapshot(null, legacyTraceId, ThreadContext.getImmutableContext(), lock);
        }
        if (lock != null) {
            return new ContextSnapshot(null, null, ThreadContext.getImmutableContext(), lock);
        }
        return NOOP;
    }

    /**
     * 从入站传播载体（EventBus / gRPC headers）提取链路上下文快照。
     * <p>
     * 双读：W3C {@code traceparent}（全局 Propagator）优先，缺失时兜底旧
     * {@code x-trace-id}/{@code x-span-id}（兼容期，命中计 {@code tracing.legacy.header.fallback}）；
     * 两处都无效时返回仅含旧 {@code x-trace-id}（如有）的降级快照。
     *
     * @param serviceTag 服务标签（指标低基数维度，可为 null）
     */
    public static ContextSnapshot extract(MultiMap headers, String serviceTag) {
        LockPropagation lock = lockFromHeaders(headers);
        Context extracted = OTelInitializer.propagator()
                .extract(Context.current(), headers, OTelInitializer.MULTIMAP_GETTER);
        SpanContext spanContext = Span.fromContext(extracted).getSpanContext();
        if (spanContext.isValid()) {
            return new ContextSnapshot(extracted, spanContext.getTraceId(),
                    ThreadContext.getImmutableContext(), lock);
        }
        String legacyTraceId = headers != null ? headers.get(OTelInitializer.LEGACY_TRACE_ID_HEADER) : null;
        String legacySpanId = headers != null ? headers.get(OTelInitializer.LEGACY_SPAN_ID_HEADER) : null;
        if (legacyTraceId != null && legacyTraceId.length() == 32
                && legacySpanId != null && legacySpanId.length() == 16) {
            SpanContext remoteParent = SpanContext.createFromRemoteParent(
                    legacyTraceId, legacySpanId, TraceFlags.getSampled(), TraceState.getDefault());
            if (remoteParent.isValid()) {
                if (serviceTag != null) {
                    MetricsManager.increment(TracingMetric.LEGACY_HEADER_FALLBACK, "service", serviceTag);
                }
                Context wrapped = Context.current().with(Span.wrap(remoteParent));
                return new ContextSnapshot(wrapped, legacyTraceId, ThreadContext.getImmutableContext(), lock);
            }
        }
        if (legacyTraceId != null && !legacyTraceId.isEmpty()) {
            return new ContextSnapshot(null, legacyTraceId, ThreadContext.getImmutableContext(), lock);
        }
        if (lock != null) {
            return new ContextSnapshot(null, null, ThreadContext.getImmutableContext(), lock);
        }
        return NOOP;
    }

    public ContextSnapshot withLock(LockPropagation lock) {
        if (lock == lockPropagation) {
            return this;
        }
        if (this == NOOP && lock == null) {
            return this;
        }
        return new ContextSnapshot(otelContext, traceId, mdc, lock);
    }

    public boolean hasLock() {
        return lockPropagation != null;
    }

    private static LockPropagation lockFromHeaders(MultiMap headers) {
        if (headers == null) {
            return null;
        }
        String hint = headers.get(LockContextHeaders.SCOPE);
        if (hint == null || hint.isEmpty()) {
            return null;
        }
        return LockScopeHintCodec.decode(hint, LockContextRuntime.current().maxBranchDepth())
                .map(decoded -> new LockPropagation(
                        new LockScopeSnapshot(decoded.scopeId(), decoded.branchPath(), "",
                                null, LockScopeSnapshot.Mode.HINT_ONLY),
                        decoded.scopeId().ownerEpoch(), 0))
                .orElse(null);
    }

    /** 是否携带有效 OTel 链路（决定消费侧能否挂接子 Span / 注入 traceparent） */
    public boolean hasValidSpan() {
        return otelContext != null && Span.fromContext(otelContext).getSpanContext().isValid();
    }

    /**
     * 在消费线程恢复本快照（激活 OTel Context + 日志 MDC），返回组合 Scope：
     * close 时恢复消费线程此前的 OTel Context 与 MDC 快照（线程复用不串扰）。
     */
    public Scope activate() {
        Map<String, String> previousMdc = ThreadContext.getImmutableContext();
        LockPropagation previousLock = this == NOOP ? null : LockContexts.current();
        if (this != NOOP) {
            LockContexts.activate(lockPropagation);
        }
        if (otelContext != null) {
            Scope otelScope = otelContext.makeCurrent();
            OTelInitializer.syncMdcFromContext(otelContext);
            restoreCapturedMdc();
            return () -> {
                try {
                    otelScope.close();
                } finally {
                    if (this != NOOP) {
                        LockContexts.activate(previousLock);
                    }
                    OTelInitializer.restoreMdc(previousMdc);
                }
            };
        }
        if (traceId != null && !traceId.isEmpty()) {
            MdcUtil.putTraceId(traceId);
        }
        restoreCapturedMdc();
        return () -> {
            if (this != NOOP) {
                LockContexts.activate(previousLock);
            }
            OTelInitializer.restoreMdc(previousMdc);
        };
    }

    /**
     * 还原捕获时刻的日志 MDC（消费线程是池化线程，其既有 MDC 多为残留垃圾，
     * 捕获值才是权威；仅 trace/span 键例外——由 {@code syncMdcFromContext} 从当前
     * Span 同步，优先于捕获时刻的旧值）
     */
    private void restoreCapturedMdc() {
        if (mdc == null || mdc.isEmpty()) {
            return;
        }
        mdc.forEach((key, value) -> {
            if (MdcUtil.TRACE_ID.equals(key) || MdcUtil.SPAN_ID.equals(key) || value == null) {
                return;
            }
            ThreadContext.put(key, value);
        });
    }

    /** 在恢复的上下文中执行任务（进入恢复 → 执行 → 精确还原） */
    public void run(Runnable task) {
        try (Scope ignored = activate()) {
            task.run();
        }
    }

    /** 在恢复的上下文中执行任务并返回结果（进入恢复 → 执行 → 精确还原） */
    public <T> T call(Callable<T> task) throws Exception {
        try (Scope ignored = activate()) {
            return task.call();
        }
    }
}
