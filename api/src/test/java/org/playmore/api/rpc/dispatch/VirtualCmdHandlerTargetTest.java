package org.playmore.api.rpc.dispatch;

import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.exception.GameError;
import org.playmore.api.handler.BaseFutureHandler;
import org.playmore.api.handler.abs.BaseVoidHandler;
import org.playmore.common.transport.grpc.execution.RpcExecutionSettings;
import org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.fail;

/**
 * {@link VirtualCmdHandlerTarget} 单元测试（doc/refactor/48 §6.5 / §17.2 P3 验收）。
 * <ul>
 *   <li>call：binding handler 在虚拟线程创建并执行、返回 RpcResponse；</li>
 *   <li>call 到非 call-capable handler（BaseVoidHandler）→ failed future；</li>
 *   <li>call 超载 → busy 响应（SERVER_IS_BUSY 业务码，gRPC Status OK）；</li>
 *   <li>cast 正常：fire-and-forget 提交（不阻塞、无回包）；</li>
 *   <li>cast immediate reject（overload）→ 同步抛 {@link RpcDispatchRejectedException}；</li>
 *   <li>提交线程不执行 handler（handler 只在虚拟线程上跑）。</li>
 * </ul>
 */
public class VirtualCmdHandlerTargetTest {

    private static final int RQ_CMD = 1101;
    private static final int RS_CMD = 1102;
    private static final int BUSY_CODE = GameError.SERVER_IS_BUSY.getCode();

    private Vertx vertx;
    private RpcVirtualExecutionDomain domain;

    /** 有回包测试 handler（记录执行线程，返回固定 code） */
    static class TestFutureHandler extends BaseFutureHandler<RpcRequest> {
        final AtomicReference<Thread> ranOn = new AtomicReference<>();
        volatile int code = 200;

        @Override
        protected RpcRequest response() {
            ranOn.set(Thread.currentThread());
            return RpcRequest.newBuilder().setCmdId(RQ_CMD).build();
        }

        @Override
        public void handleInvokeThrowable(Throwable t) {
            throw new AssertionError("handler 执行异常", t);
        }
    }

    /** 无回包测试 handler */
    static class TestVoidHandler extends BaseVoidHandler {
        final AtomicReference<Thread> ranOn = new AtomicReference<>();

        @Override
        protected void action() {
            ranOn.set(Thread.currentThread());
        }
    }

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
        domain = new RpcVirtualExecutionDomain(new RpcExecutionSettings(4, 8, 100, 1000));
        domain.start(vertx);
    }

    @After
    public void tearDown() throws Exception {
        domain.shutdown();
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static RpcHandlerBinding bindingOf(BaseFutureHandler<?> factoryTarget) {
        return new RpcHandlerBinding(RQ_CMD, RS_CMD, factoryTarget.getClass().getSimpleName(),
                factoryTarget.getClass(), () -> factoryTarget, null);
    }

    private static RpcHandlerBinding voidBinding(TestVoidHandler handler) {
        return new RpcHandlerBinding(RQ_CMD, 0, handler.getClass().getSimpleName(),
                handler.getClass(), () -> handler, null);
    }

    private static RpcRequest request() {
        return RpcRequest.newBuilder().setCmdId(RQ_CMD).setRoleId(10001).build();
    }

    /** call：handler 在虚拟线程执行并返回 RpcResponse */
    @Test
    public void callExecutesHandlerOnVirtualThread() throws Exception {
        TestFutureHandler handler = new TestFutureHandler();
        VirtualCmdHandlerTarget target = new VirtualCmdHandlerTarget(
                bindingOf(handler), domain, "test-ops", BUSY_CODE);

        RpcResponse response = target.call(request())
                .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);

        assertEquals("BaseFutureHandler 应返回其回包", GameError.OK.getCode(), response.getCode());
        assertTrue("handler 必须在虚拟线程执行", handler.ranOn.get().isVirtual());
    }

    /** call 到非 call-capable handler → failed future（禁止 null 伪装成功） */
    @Test
    public void callFailsForVoidHandler() throws Exception {
        TestVoidHandler handler = new TestVoidHandler();
        VirtualCmdHandlerTarget target = new VirtualCmdHandlerTarget(
                voidBinding(handler), domain, "test-ops", BUSY_CODE);

        CompletableFuture<Throwable> failure = new CompletableFuture<>();
        target.call(request()).onFailure(failure::complete);
        Throwable t = failure.get(5, TimeUnit.SECONDS);
        assertTrue("非 call-capable 必须明确失败",
                t.getMessage().contains("不支持 RpcResponse call"));
    }

    /** call 超载 → busy 响应（SERVER_IS_BUSY 业务码，succeeded future） */
    @Test
    public void callOverloadReturnsBusyResponse() throws Exception {
        RpcVirtualExecutionDomain tinyDomain =
                new RpcVirtualExecutionDomain(new RpcExecutionSettings(1, 0, 10_000, 1000));
        tinyDomain.start(vertx);
        try {
            TestFutureHandler holder = new TestFutureHandler() {
                @Override
                protected RpcRequest response() {
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                    return super.response();
                }
            };
            VirtualCmdHandlerTarget tinyTarget = new VirtualCmdHandlerTarget(
                    bindingOf(holder), tinyDomain, "test-ops", BUSY_CODE);
            tinyTarget.call(request());

            long deadline = System.currentTimeMillis() + 2000;
            while (tinyDomain.activeCount() < 1 && System.currentTimeMillis() < deadline) {
                Thread.sleep(10);
            }

            RpcResponse busy = tinyTarget.call(request())
                    .toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals("超载必须回 busy 业务码响应（成功完成而非 failed future）",
                    BUSY_CODE, busy.getCode());
        } finally {
            tinyDomain.shutdown();
        }
    }

    /** cast 正常：提交即返回（fire-and-forget），handler 在虚拟线程执行 */
    @Test
    public void castSubmitsWithoutWaiting() throws Exception {
        TestVoidHandler handler = new TestVoidHandler();
        VirtualCmdHandlerTarget target = new VirtualCmdHandlerTarget(
                voidBinding(handler), domain, "test-ops", BUSY_CODE);

        target.cast(request());

        long deadline = System.currentTimeMillis() + 2000;
        while (handler.ranOn.get() == null && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        assertTrue("handler 应已在虚拟线程执行", handler.ranOn.get().isVirtual());
    }

    /** cast immediate reject（overload）→ 同步抛 RpcDispatchRejectedException */
    @Test
    public void castOverloadThrowsImmediately() throws Exception {
        RpcVirtualExecutionDomain tinyDomain =
                new RpcVirtualExecutionDomain(new RpcExecutionSettings(1, 0, 10_000, 1000));
        tinyDomain.start(vertx);
        try {
            TestVoidHandler holder = new TestVoidHandler() {
                @Override
                protected void action() {
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                }
            };
            VirtualCmdHandlerTarget tinyTarget = new VirtualCmdHandlerTarget(
                    voidBinding(holder), tinyDomain, "test-ops", BUSY_CODE);
            tinyTarget.cast(request());

            long deadline = System.currentTimeMillis() + 2000;
            while (tinyDomain.activeCount() < 1 && System.currentTimeMillis() < deadline) {
                Thread.sleep(10);
            }

            RpcDispatchRejectedException rejected =
                    assertThrows("immediate overload 必须同步抛出", RpcDispatchRejectedException.class,
                            () -> tinyTarget.cast(request()));
            assertEquals("overload", rejected.reason());
        } finally {
            tinyDomain.shutdown();
        }
    }

    /** draining（停机 drain 中）cast 也立即拒绝 */
    @Test
    public void castDrainingThrowsImmediately() {
        domain.shutdown();

        TestVoidHandler handler = new TestVoidHandler();
        VirtualCmdHandlerTarget target = new VirtualCmdHandlerTarget(
                voidBinding(handler), domain, "test-ops", BUSY_CODE);

        RpcDispatchRejectedException rejected = assertThrows(
                "draining 中 cast 必须同步抛出", RpcDispatchRejectedException.class,
                () -> target.cast(request()));
        assertEquals("draining", rejected.reason());
        // tearDown 会再次 shutdown，幂等
    }

    /** call-capable 判定来自 binding（BaseFutureHandler 系 = true，其他 = false） */
    @Test
    public void callCapabilityFromBinding() {
        assertTrue(bindingOf(new TestFutureHandler()).callCapable());
        assertEquals(voidBinding(new TestVoidHandler()).callCapable(), false);
    }
}
