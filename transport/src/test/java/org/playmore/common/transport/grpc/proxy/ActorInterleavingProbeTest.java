package org.playmore.common.transport.grpc.proxy;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.Promise;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.Message;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 探针：Actor（单实例 Verticle）内 handler 挂起期间，哪些消息会被派发进来。
 * <p>
 * 结论决定「Actor 串行」的真实边界：是「整个 Actor 逐条处理」，还是「每个 consumer 各自逐条」。
 */
public class ActorInterleavingProbeTest {

    private static final String SLOW = "probe.slow";
    private static final String OTHER = "probe.other";

    private Vertx vertx;
    private final List<String> trace = Collections.synchronizedList(new ArrayList<>());
    /** 手动控制的闸门：观察完成后才放行 */
    private final Promise<String> gate = Promise.promise();

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
    }

    @After
    public void tearDown() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    /** 同一 consumer + handler 内 await：方法调用尚未返回 */
    @Test
    public void awaitBlocksNextMessageOfSameConsumer() throws Exception {
        deploy(true);
        System.out.println("[probe] === 同一 consumer，handler 内 await ===");
        Future<Message<Object>> a = vertx.eventBus().request(SLOW, "A");
        Future<Message<Object>> b = vertx.eventBus().request(SLOW, "B");
        report(Future.all(a, b));
    }

    /** 同一 consumer + handler 立即返回、回调异步回包 */
    @Test
    public void immediateReturnLetsNextMessageOfSameConsumerIn() throws Exception {
        deploy(false);
        System.out.println("[probe] === 同一 consumer，handler 立即返回（异步回包）===");
        Future<Message<Object>> a = vertx.eventBus().request(SLOW, "A");
        Future<Message<Object>> b = vertx.eventBus().request(SLOW, "B");
        report(Future.all(a, b));
    }

    /**
     * 同一 Verticle 的<b>另一个</b> consumer：await 交还了 TaskQueue 名额，
     * 别的 consumer 的投递循环并不在这条挂起的调用栈上，理应能跑。
     * <p>
     * 对应真实场景：{@code BaseVerticle} 给每个 Actor 注册归并入口 consumer + 每个广播事件
     * 各一个 consumer，归并事件处理中 await 时，广播事件能否插进来。
     */
    @Test
    public void awaitDoesNotBlockAnotherConsumerOfSameActor() throws Exception {
        deploy(true);
        System.out.println("[probe] === 同一 Actor 的另一个 consumer ===");
        Future<Message<Object>> a = vertx.eventBus().request(SLOW, "A");
        Thread.sleep(200);
        Future<Message<Object>> x = vertx.eventBus().request(OTHER, "X");
        report(Future.all(a, x));
    }

    private void deploy(boolean awaitInHandler) throws Exception {
        vertx.deployVerticle(() -> new AbstractVerticle() {
            @Override
            public void start() {
                vertx.eventBus().<String>consumer(SLOW, msg -> {
                    String id = msg.body();
                    trace.add("enter-slow-" + id);
                    if (awaitInHandler) {
                        PmFuture.await(gate.future());
                        trace.add("exit-slow-" + id);
                        msg.reply("ok");
                    } else {
                        gate.future().onComplete(ar -> {
                            trace.add("exit-slow-" + id);
                            msg.reply("ok");
                        });
                    }
                });
                // 同一个 Verticle 的第二个 consumer（等价于 BaseVerticle 的广播 consumer）
                vertx.eventBus().<String>consumer(OTHER, msg -> {
                    trace.add("other-" + msg.body());
                    msg.reply("ok");
                });
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD).setInstances(1))
                .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private void report(Future<?> all) throws Exception {
        Thread.sleep(500);
        List<String> beforeGate = new ArrayList<>(trace);
        gate.complete("go");
        all.toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
        System.out.println("[probe] 放行前 trace = " + beforeGate);
        System.out.println("[probe] 最终   trace = " + trace);
    }
}
