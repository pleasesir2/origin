package org.playmore.common.transport.grpc.execution;

import io.vertx.core.Vertx;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * {@link RpcExecutionContext} / {@link RpcRequestContextSnapshot} 单元测试（doc/refactor/47 §7.1）。
 * <p>
 * 锁定：requireVirtual 断言语义（虚拟线程通过 / 平台线程 fail-fast）、
 * 执行域线程上下文的进入/退出清理、快照的 hasValidSpan 判定。
 *
 * @author zhangpeng
 */
public class RpcExecutionContextTest {

    /** §7.1-2 衍生：requireVirtual 在虚拟线程上通过 */
    @Test
    public void requireVirtualPassesOnVirtualThread() throws Exception {
        Vertx vertx = Vertx.vertx();
        try {
            RpcVirtualExecutionDomain domain = new RpcVirtualExecutionDomain(new RpcExecutionSettings(2, 4, 100, 500));
            domain.start(vertx);
            CompletableFuture<Void> done = new CompletableFuture<>();
            domain.submit("svc", "m", () -> {
                try {
                    RpcExecutionContext.requireVirtual();   // 虚拟线程上必须通过
                    done.complete(null);
                } catch (Throwable t) {
                    done.completeExceptionally(t);
                }
            }, () -> done.completeExceptionally(new AssertionError("不应拒绝")));
            done.get(5, TimeUnit.SECONDS);
            domain.shutdown();
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    /** requireVirtual 在平台线程（JUnit 主线程）上必须 fail-fast（框架回归捕获语义） */
    @Test
    public void requireVirtualFailsFastOnPlatformThread() {
        assertFalseWithVirtualAssertion();
    }

    private static void assertFalseWithVirtualAssertion() {
        try {
            RpcExecutionContext.requireVirtual();
            fail("平台线程上 requireVirtual 必须抛 IllegalStateException");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("doc/refactor/47"));
        }
    }

    /** enter/exit 配对：退出后 current() 归 null（任务后 ThreadLocal 无残留） */
    @Test
    public void enterExitClearsThreadLocal() {
        assertNull(RpcExecutionContext.current());
        RpcExecutionContext.enter(new RpcRequestContextSnapshot(null, "trace-1", "42"), "svc/m");
        try {
            assertNotNull(RpcExecutionContext.current());
            assertEquals("trace-1", RpcExecutionContext.current().snapshot().traceId());
            assertEquals("42", RpcExecutionContext.current().snapshot().roleId());
            assertEquals("svc/m", RpcExecutionContext.current().fullMethodName());
        } finally {
            RpcExecutionContext.exit();
        }
        assertNull("exit 后 ThreadLocal 必须清空", RpcExecutionContext.current());
    }

    /** 快照 hasValidSpan：无 OTel Context（null）时为 false */
    @Test
    public void snapshotWithoutSpanIsInvalid() {
        RpcRequestContextSnapshot snapshot = new RpcRequestContextSnapshot(null, "t", null);
        assertNull(snapshot.otelContext());
        assertTrue(!snapshot.hasValidSpan());
        assertEquals("t", snapshot.traceId());
        assertNull(snapshot.roleId());
    }
}
