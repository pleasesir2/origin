package org.playmore.common.transport.grpc.proxy;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Context;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * 探针：确认 EventBus 请求-应答的两半各自跑在哪个 context 上。
 * <p>
 * 拓扑与 HotfixActor 一致：WORKER Verticle 向 VIRTUAL_THREAD Verticle 发 request 并阻塞等应答。
 */
public class EventBusReplyContextProbeTest {

    private static final String ADDRESS = "probe.echo";

    private Vertx vertx;

    @Before
    public void setUp() throws Exception {
        vertx = Vertx.vertx();
        // 应答方：虚拟线程 Verticle，模拟 PlayerActor / MongoDbActor
        vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                vertx.eventBus().<String>consumer(ADDRESS, msg -> {
                    responderThread.set(Thread.currentThread().toString());
                    msg.reply("pong");
                });
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD))
                .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    @After
    public void tearDown() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private static final AtomicReference<String> responderThread = new AtomicReference<>();

    @Test
    public void workerBlockingOnEventBusReplyDeadlocks() throws Exception {
        AtomicReference<Context> workerContext = new AtomicReference<>();
        vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                workerContext.set(context);
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.WORKER))
                .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);

        CompletableFuture<Object> outcome = new CompletableFuture<>();
        workerContext.get().runOnContext(v -> {
            try {
                Object reply = vertx.eventBus().request(ADDRESS, "ping")
                        .map(msg -> (Object) msg.body())
                        .toCompletionStage().toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
                outcome.complete(reply);
            } catch (Throwable error) {
                outcome.complete(error);
            }
        });

        Object result = outcome.get(20, TimeUnit.SECONDS);
        System.out.println("[probe] 应答方执行线程 = " + responderThread.get());
        System.out.println("[probe] 发起方阻塞等待结果 = " + result);
        assertNotNull("应答方应当收到并处理了消息", responderThread.get());
        assertTrue("WORKER 上阻塞等 EventBus 应答应超时，实际: " + result, result instanceof TimeoutException);
    }

    @Test
    public void workerAsyncOnEventBusReplyWorks() throws Exception {
        AtomicReference<Context> workerContext = new AtomicReference<>();
        vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                workerContext.set(context);
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.WORKER))
                .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);

        CompletableFuture<Object> outcome = new CompletableFuture<>();
        workerContext.get().runOnContext(v -> vertx.eventBus().request(ADDRESS, "ping")
                .onComplete(ar -> outcome.complete(ar.succeeded() ? ar.result().body() : ar.cause())));

        Object result = outcome.get(20, TimeUnit.SECONDS);
        System.out.println("[probe] 异步编排结果 = " + result);
        assertTrue("异步编排应正常拿到应答，实际: " + result, "pong".equals(result));
    }
}
