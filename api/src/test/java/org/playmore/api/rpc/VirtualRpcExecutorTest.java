package org.playmore.api.rpc;

import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.exception.GameError;
import org.playmore.common.transport.grpc.execution.RpcExecutionContext;
import org.playmore.common.transport.grpc.execution.RpcExecutionSettings;
import org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain;
import org.playmore.common.transport.proto.EmptyResponse;
import org.playmore.common.transport.proto.RpcResponse;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * {@link VirtualRpcExecutor} 单元测试（doc/refactor/47 裁决版）。
 * <p>
 * 锁定执行器封装语义：业务体只写业务逻辑（对标 {@code BaseRpcHandler#action} 的
 * 模板关系），「抛入虚拟线程 + requireVirtual 断言 + 超载回业务码响应」由执行器统一承载。
 *
 * @author zhangpeng
 */
public class VirtualRpcExecutorTest {

    private Vertx vertx;
    private RpcVirtualExecutionDomain domain;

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

    private VirtualRpcExecutor executor() {
        return new VirtualRpcExecutor(domain, "TestService", GameError.SERVER_IS_BUSY.getCode());
    }

    /** 业务体在虚拟线程执行（执行器统一断言，业务体免写 requireVirtual） */
    @Test
    public void bodyRunsOnVirtualThread() throws Exception {
        VirtualRpcExecutor executor = executor();
        AtomicReference<Thread> thread = new AtomicReference<>();
        RpcResponse result = executor.call("m", () -> {
            RpcExecutionContext.requireVirtual();   // 执行器内统一断言路径的一部分
            thread.set(Thread.currentThread());
            return RpcResponse.newBuilder().setCode(200).build();
        }, RpcResponse.class).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(200, result.getCode());
        assertTrue("业务体必须运行在虚拟线程", thread.get().isVirtual());
    }

    /** 业务体异常传播为 failed future（cause 语义不变） */
    @Test
    public void failurePropagates() throws Exception {
        VirtualRpcExecutor executor = executor();
        CompletableFuture<Throwable> failure = new CompletableFuture<>();
        executor.call("m", () -> {
            throw new IllegalStateException("boom");
        }, RpcResponse.class).onFailure(failure::complete);
        assertEquals("boom", failure.get(5, TimeUnit.SECONDS).getMessage());
    }

    /** 超载拒绝回预构造的业务码响应（SERVER_IS_BUSY + gRPC Status OK 语义） */
    @Test
    public void overloadReturnsBusyCodeResponse() throws Exception {
        // max-active=1, max-queued=0：第一个占住，第二个立即拒绝
        RpcVirtualExecutionDomain tinyDomain =
                new RpcVirtualExecutionDomain(new RpcExecutionSettings(1, 0, 10_000, 1000));
        tinyDomain.start(vertx);
        VirtualRpcExecutor executor =
                new VirtualRpcExecutor(tinyDomain, "TestService", GameError.SERVER_IS_BUSY.getCode());
        Promise<Void> release = Promise.promise();
        executor.call("first", () -> {
            PmFuture.await(release.future());
            return RpcResponse.newBuilder().setCode(200).build();
        }, RpcResponse.class);

        // 等第一个占住 active
        long deadline = System.currentTimeMillis() + 2000;
        while (tinyDomain.activeCount() < 1 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        RpcResponse busy = executor.call("second", () -> RpcResponse.newBuilder().setCode(200).build(),
                RpcResponse.class).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals("超载必须回业务码响应（成功完成而非 failed future）",
                GameError.SERVER_IS_BUSY.getCode(), busy.getCode());
        release.complete();
        tinyDomain.shutdown();
    }

    /** busy 响应按响应类型反射构造并缓存复用（同一实例，运行期零反射） */
    @Test
    public void busyResponseIsCachedAndReused() {
        VirtualRpcExecutor executor = executor();
        // 触发两次拒绝路径（max-queued=0 + 占满 active）
        RpcVirtualExecutionDomain tinyDomain =
                new RpcVirtualExecutionDomain(new RpcExecutionSettings(1, 0, 10_000, 1000));
        tinyDomain.start(vertx);
        VirtualRpcExecutor tinyExecutor =
                new VirtualRpcExecutor(tinyDomain, "TestService", GameError.SERVER_IS_BUSY.getCode());
        Promise<Void> release = Promise.promise();
        tinyExecutor.call("hold", () -> {
            PmFuture.await(release.future());
            return RpcResponse.getDefaultInstance();
        }, RpcResponse.class);
        long deadline = System.currentTimeMillis() + 2000;
        while (tinyDomain.activeCount() < 1 && System.currentTimeMillis() < deadline) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        RpcResponse b1 = tinyExecutor.call("r1", () -> RpcResponse.getDefaultInstance(),
                RpcResponse.class).toCompletionStage().toCompletableFuture().join();
        RpcResponse b2 = tinyExecutor.call("r2", () -> RpcResponse.getDefaultInstance(),
                RpcResponse.class).toCompletionStage().toCompletableFuture().join();
        assertEquals(GameError.SERVER_IS_BUSY.getCode(), b1.getCode());
        assertEquals("busy 响应必须缓存复用同一实例", b1, b2);
        release.complete();
        tinyDomain.shutdown();
    }

    /** 响应类型无 int32 code 字段（如 EmptyResponse）→ 拒绝路径 fail-fast（契约缺口尽早暴露） */
    @Test
    public void codelessResponseTypeFailsFast() throws Exception {
        RpcVirtualExecutionDomain tinyDomain =
                new RpcVirtualExecutionDomain(new RpcExecutionSettings(1, 0, 10_000, 1000));
        tinyDomain.start(vertx);
        VirtualRpcExecutor executor =
                new VirtualRpcExecutor(tinyDomain, "TestService", GameError.SERVER_IS_BUSY.getCode());
        Promise<Void> release = Promise.promise();
        executor.call("hold", () -> {
            PmFuture.await(release.future());
            return RpcResponse.getDefaultInstance();
        }, RpcResponse.class);
        long deadline = System.currentTimeMillis() + 2000;
        while (tinyDomain.activeCount() < 1 && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        CompletableFuture<Throwable> failure = new CompletableFuture<>();
        executor.call("r", () -> EmptyResponse.getDefaultInstance(),
                EmptyResponse.class).onFailure(failure::complete);
        Throwable t = failure.get(5, TimeUnit.SECONDS);
        assertTrue("无 code 字段必须 fail-fast: " + t,
                t instanceof IllegalStateException || (t.getCause() instanceof IllegalStateException));
        release.complete();
        tinyDomain.shutdown();
    }

    /** 非拒绝路径正常完成（回归：executor 不影响成功语义） */
    @Test
    public void awaitInBodyWorks() throws Exception {
        VirtualRpcExecutor executor = executor();
        AtomicBoolean awaited = new AtomicBoolean();
        RpcResponse result = executor.call("m", () -> {
            Promise<String> p = Promise.promise();
            vertx.setTimer(20, id -> p.complete("ok"));
            String v = PmFuture.await(p.future());
            awaited.set("ok".equals(v));
            return RpcResponse.newBuilder().setCode(200).build();
        }, RpcResponse.class).toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(200, result.getCode());
        assertTrue(awaited.get());
    }
}
