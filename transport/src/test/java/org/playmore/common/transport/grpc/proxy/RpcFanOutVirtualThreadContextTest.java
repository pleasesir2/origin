package org.playmore.common.transport.grpc.proxy;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Context;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.transport.proto.GroovyExecuteRequest;
import org.playmore.common.transport.proto.GroovyExecuteResponse;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * fan-out 在有序调度上下文（{@link ThreadingModel#VIRTUAL_THREAD} / {@link ThreadingModel#WORKER}）
 * 中的等待方式单测。
 * <p>
 * 复现真实拓扑：account 的 HTTP handler 跑在虚拟线程上下文里发起 ALL 调用，逐节点 gRPC
 * 响应回调被投递到<b>同一个上下文</b>。这两种上下文都由 {@code TaskQueue} 串行调度，队列只在
 * 当前 task 的 {@code run()} 返回、或 task 主动挂起时才推进，因此"等结果的方式"直接决定
 * 响应回调有没有机会执行：
 * <ul>
 *   <li>{@link Future#await} → {@code Execution.trySuspend()} 交还调度名额 → 回调可执行</li>
 *   <li>{@code CompletableFuture.get()} → 只 park 线程，名额不交还 → 回调饿死至超时</li>
 * </ul>
 * 这正是"gm-admin 执行 Groovy 时 scope=one 正常、scope=all 必然超时报无节点"的成因，
 * 也是 {@link RpcFanOut#call} 只返回 Vert.x Future、调用方必须 {@code await} 的原因。
 * <p>
 * WORKER 一并覆盖，是因为该模型同样串行（{@code WorkerTaskQueue}），并非只有虚拟线程才有此约束。
 */
public class RpcFanOutVirtualThreadContextTest {

    /** 聚合窗口/等待上限（秒）：正例足够宽，反例要短，避免拖慢构建 */
    private static final long AWAIT_SECONDS = 5;
    private static final long STARVED_SECONDS = 2;

    private Vertx vertx;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
    }

    @After
    public void tearDown() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    @Test
    public void awaitYieldsVirtualThreadContextSoDeferredNodeResultsArrive() throws Exception {
        Object outcome = runOnOrderedContext(ThreadingModel.VIRTUAL_THREAD, invoker -> PmFuture.await(RpcFanOut
                .call(invoker, GroovyExecuteRequest.getDefaultInstance(), AWAIT_SECONDS)
                .timeout(AWAIT_SECONDS, TimeUnit.SECONDS)));

        assertTrue("await 应拿到逐节点结果，实际: " + outcome, outcome instanceof Map);
        @SuppressWarnings("unchecked")
        Map<Integer, GroovyExecuteResponse> results = (Map<Integer, GroovyExecuteResponse>) outcome;
        assertEquals(2, results.size());
        assertEquals("node-1", results.get(1).getResult());
        assertEquals("node-2", results.get(2).getResult());
    }

    /**
     * WORKER 上下文连 await 都不允许：{@code WorkerExecutor.unwrapWorkerExecutor()} 对
     * 平台 {@code VertxThread}（worker 与 event-loop 皆然）直接抛
     * {@code IllegalStateException}。因此 WORKER Verticle 里<b>没有</b>合法的阻塞等待方式，
     * 跨 Actor / Mongo 的结果只能用 Future 编排（{@code compose}/{@code map}）异步串起来。
     */
    @Test
    public void awaitIsRejectedOnWorkerThread() throws Exception {
        Object outcome = runOnOrderedContext(ThreadingModel.WORKER, invoker -> PmFuture.await(RpcFanOut
                .call(invoker, GroovyExecuteRequest.getDefaultInstance(), AWAIT_SECONDS)
                .timeout(AWAIT_SECONDS, TimeUnit.SECONDS)));

        assertTrue("WORKER 线程上 await 应被 Vert.x 拒绝，实际: " + outcome,
                outcome instanceof IllegalStateException);
    }

    /**
     * 反例锁定：阻塞式等待会饿死同上下文的回报任务（两种有序模型表现一致）。
     * <p>
     * 本用例失败说明 Vert.x 的调度语义变了（阻塞也会交还名额），
     * 届时 {@link RpcFanOut} 的 await 约束可以放宽，而不是改本用例的断言。
     */
    @Test
    public void blockingGetStarvesDeferredNodeResultsOnVirtualThread() throws Exception {
        assertNodeResultsStarved(ThreadingModel.VIRTUAL_THREAD);
    }

    @Test
    public void blockingGetStarvesDeferredNodeResultsOnWorker() throws Exception {
        assertNodeResultsStarved(ThreadingModel.WORKER);
    }

    private void assertNodeResultsStarved(ThreadingModel model) throws Exception {
        Object outcome = runOnOrderedContext(model, invoker -> RpcFanOut
                .call(invoker, GroovyExecuteRequest.getDefaultInstance(), 0)
                .toCompletionStage().toCompletableFuture()
                .get(STARVED_SECONDS, TimeUnit.SECONDS));

        assertTrue(model + " 下阻塞等待应因回报任务排不上队而超时，实际: " + outcome,
                outcome instanceof TimeoutException);
    }

    /** 等待策略；由调用方决定怎么等同一个 fan-out，异常一律作为结果回传 */
    @FunctionalInterface
    private interface FanOutAwait {
        Object await(RpcFanOut.FutureInvoker<GroovyExecuteRequest, GroovyExecuteResponse> invoker)
                throws Exception;
    }

    /**
     * 在指定线程模型的上下文里跑一次 fan-out，逐节点回报被推迟成同上下文的另一个 task
     * （等同于 gRPC 响应回调的投递方式），返回结果或抛出的异常。
     */
    private Object runOnOrderedContext(ThreadingModel model, FanOutAwait strategy) throws Exception {
        AtomicReference<Context> contextRef = new AtomicReference<>();
        vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                contextRef.set(context);
            }
        }, new DeploymentOptions().setThreadingModel(model))
                .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
        Context context = contextRef.get();
        assertNotNull("未能取得 " + model + " 上下文", context);

        CompletableFuture<Object> outcome = new CompletableFuture<>();
        context.runOnContext(v -> {
            RpcFanOut.FutureInvoker<GroovyExecuteRequest, GroovyExecuteResponse> invoker = request -> {
                @SuppressWarnings("unchecked")
                FanOutResultObserver<GroovyExecuteResponse> fanOut =
                        (FanOutResultObserver<GroovyExecuteResponse>) FanOutScope.current();
                context.runOnContext(ignored -> {
                    fanOut.onNodeResult(1, GroovyExecuteResponse.newBuilder().setResult("node-1").build());
                    fanOut.onNodeResult(2, GroovyExecuteResponse.newBuilder().setResult("node-2").build());
                    fanOut.onCompleted();
                });
                return Future.succeededFuture(null);
            };
            try {
                outcome.complete(strategy.await(invoker));
            } catch (Throwable error) {
                outcome.complete(error);
            }
        });
        return outcome.get(AWAIT_SECONDS + 10, TimeUnit.SECONDS);
    }
}
