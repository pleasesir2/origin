package org.playmore.common.transport.grpc.tracing;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import org.apache.logging.log4j.ThreadContext;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.transport.grpc.provider.ProviderFutureProxyFactory;
import org.playmore.common.util.MdcUtil;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * {@link ContextSnapshot} 上锁测试：跨线程链路上下文「捕获 → 恢复 → 精确还原」语义。
 * <p>
 * 不依赖真实 SDK（测试环境 {@link OTelInitializer#isEnabled()} 恒为 false），
 * 用 {@code Span.wrap(合法 SpanContext)} 构造可传播的 non-recording Span ——
 * 这正是「未采样但链路有效」的生产形态。
 *
 * @author zhangpeng
 */
public class ContextSnapshotTest {

    private static final String TRACE_ID = "0123456789abcdef0123456789abcdef";
    private static final String SPAN_ID = "0123456789abcdef";

    private Vertx vertx;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        ThreadContext.clearAll();
    }

    @After
    public void tearDown() throws Exception {
        ThreadContext.clearAll();
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static Context validSpanContext() {
        return Context.root().with(Span.wrap(SpanContext.create(
                TRACE_ID, SPAN_ID, TraceFlags.getSampled(), TraceState.getDefault())));
    }

    // ======================== 1. capture 语义 ========================

    /** 无链路时返回 noop 单例（热路径零分配约定） */
    @Test
    public void captureWithoutSpanReturnsNoopSingleton() {
        ContextSnapshot snapshot = ContextSnapshot.capture();
        assertSame(ContextSnapshot.noop(), snapshot);
        assertFalse(snapshot.hasValidSpan());
        assertNull(snapshot.traceId());
    }

    /** 已激活的 Span 被捕获（traceId 取自 Span） */
    @Test
    public void capturePicksUpActivatedSpan() {
        try (Scope ignored = validSpanContext().makeCurrent()) {
            ContextSnapshot snapshot = ContextSnapshot.capture();
            assertTrue(snapshot.hasValidSpan());
            assertEquals(TRACE_ID, snapshot.traceId());
        }
    }

    /** Vert.x context 兜底：EventLoop 上未激活的 serverContext 也能捕获（断链修复核心） */
    @Test
    public void captureFallsBackToVertxContextLocal() throws Exception {
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<ContextSnapshot> captured = new AtomicReference<>();
        vertx.runOnContext(v -> {
            // 模拟 gRPC Provider 入站：只写 Vert.x context（不 makeCurrent）；
            // put/get 为生产路径同款 API（ProviderFutureProxyFactory.currentOtelContext 读同一处）
            io.vertx.core.Vertx.currentContext()
                    .put(ProviderFutureProxyFactory.ACTOR_OTEL_CONTEXT_KEY, validSpanContext());
            captured.set(ContextSnapshot.capture());
            done.countDown();
        });
        assertTrue(done.await(5, TimeUnit.SECONDS));
        assertNotNull(captured.get());
        assertTrue("EventLoop 上必须经 Vert.x context 兜底捕获到链路", captured.get().hasValidSpan());
        assertEquals(TRACE_ID, captured.get().traceId());
    }

    /** 无 Span 但 MDC 有兜底 traceId：退化为「仅 traceId」快照（不产生伪链路） */
    @Test
    public void captureFallsBackToMdcTraceId() {
        MdcUtil.putTraceId(TRACE_ID);
        ContextSnapshot snapshot = ContextSnapshot.capture();
        assertFalse(snapshot.hasValidSpan());
        assertEquals(TRACE_ID, snapshot.traceId());
    }

    // ======================== 2. activate / run 恢复与精确还原 ========================

    /** 消费线程恢复链路：run 内可见 Span；结束后消费线程上下文精确还原（线程复用不串扰） */
    @Test
    public void runRestoresSpanAndRestoresConsumerContext() throws Exception {
        MdcUtil.putRoleId("999");
        AtomicReference<Throwable> error = new AtomicReference<>();
        ContextSnapshot snapshot;
        try (Scope ignored = validSpanContext().makeCurrent()) {
            MdcUtil.putRoleId("1001");
            snapshot = ContextSnapshot.capture();
        }

        Thread other = Thread.ofVirtual().start(() -> {
            try {
                MdcUtil.putRoleId("888");
                snapshot.run(() -> {
                    // 恢复段：Span 已激活 + MDC 对齐
                    assertEquals(TRACE_ID, Span.current().getSpanContext().getTraceId());
                    assertEquals("1001", MdcUtil.getRoleId());
                });
                // 精确还原：消费线程原有 MDC 不被污染，无 Span 残留
                assertEquals("888", MdcUtil.getRoleId());
                assertFalse(Span.current().getSpanContext().isValid());
            } catch (Throwable t) {
                error.set(t);
            }
        });
        other.join(5000);
        if (error.get() != null) {
            throw new AssertionError("消费线程断言失败", error.get());
        }
    }

    /** noop 快照 run 直通：任务照常执行，不产生任何上下文变更 */
    @Test
    public void noopSnapshotRunsTaskDirectly() {
        AtomicReference<String> marker = new AtomicReference<>();
        MdcUtil.putRoleId("777");
        ContextSnapshot.noop().run(() -> marker.set(MdcUtil.getRoleId()));
        assertEquals("777", marker.get());
    }

    // ======================== 3. extract 双读语义 ========================

    /** 旧 x-trace-id/x-span-id 兜底提取：构造出有效可传播链路 */
    @Test
    public void extractFallsBackToLegacyHeaders() {
        MultiMap headers = MultiMap.caseInsensitiveMultiMap()
                .set(OTelInitializer.LEGACY_TRACE_ID_HEADER, TRACE_ID)
                .set(OTelInitializer.LEGACY_SPAN_ID_HEADER, SPAN_ID);
        ContextSnapshot snapshot = ContextSnapshot.extract(headers, null);
        assertTrue("旧 header 必须兜底成有效链路", snapshot.hasValidSpan());
        assertEquals(TRACE_ID, snapshot.traceId());
    }

    /** 仅旧 x-trace-id（无 spanId）：退化为仅 traceId 的日志关联快照 */
    @Test
    public void extractWithOnlyLegacyTraceIdDegradesToTraceIdOnly() {
        MultiMap headers = MultiMap.caseInsensitiveMultiMap()
                .set(OTelInitializer.LEGACY_TRACE_ID_HEADER, TRACE_ID);
        ContextSnapshot snapshot = ContextSnapshot.extract(headers, null);
        assertFalse(snapshot.hasValidSpan());
        assertEquals(TRACE_ID, snapshot.traceId());
    }

    /** 无任何传播头：返回 noop */
    @Test
    public void extractWithoutHeadersReturnsNoop() {
        assertSame(ContextSnapshot.noop(),
                ContextSnapshot.extract(MultiMap.caseInsensitiveMultiMap(), null));
    }
}
