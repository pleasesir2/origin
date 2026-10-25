package org.playmore.common.transport.grpc.proxy;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.Message;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 探针：两个 Actor 互相请求（A 处理消息时请求 B，B 处理中又回头请求 A）会不会死锁。
 * <p>
 * 对应真实场景：PlayerActor(A) 处理「加好友」时请求 PlayerActor(B)，
 * B 处理中又回头问 A「好友数是否超限」——两次请求都落在各自的归并 consumer 上。
 */
public class ActorCircularRequestProbeTest {

    private static final String ADDR_A = "probe.actor.A";
    private static final String ADDR_B = "probe.actor.B";
    /** 短超时：死锁时不必等满默认 30s */
    private static final long SEND_TIMEOUT_MS = 1500;

    private Vertx vertx;
    private final List<String> trace = Collections.synchronizedList(new ArrayList<>());

    @Before
    public void setUp() throws Exception {
        vertx = Vertx.vertx();
        DeliveryOptions opts = new DeliveryOptions().setSendTimeout(SEND_TIMEOUT_MS);

        // Actor A：单个 consumer 同时处理「外部请求」与「B 的回调请求」（等价于归并 consumer）
        deploy(() -> vertx.eventBus().<String>consumer(ADDR_A, msg -> {
            if ("outer".equals(msg.body())) {
                trace.add("A-收到加好友请求");
                try {
                    PmFuture.await(vertx.eventBus().<String>request(ADDR_B, "go", opts));
                    trace.add("A-完成");
                    msg.reply("ok");
                } catch (Throwable e) {
                    trace.add("A-失败:" + e.getClass().getSimpleName());
                    msg.reply("fail");
                }
            } else {
                trace.add("A-回答好友数查询");
                msg.reply("count=3");
            }
        }));

        // Actor B：处理中回头请求 A
        deploy(() -> vertx.eventBus().<String>consumer(ADDR_B, msg -> {
            trace.add("B-收到，回头问 A 好友数");
            try {
                PmFuture.await(vertx.eventBus().<String>request(ADDR_A, "inner", opts));
                trace.add("B-完成");
                msg.reply("ok");
            } catch (Throwable e) {
                trace.add("B-失败:" + e.getClass().getSimpleName());
                msg.reply("fail");
            }
        }));
    }

    private void deploy(Runnable registration) throws Exception {
        vertx.deployVerticle(() -> new AbstractVerticle() {
            @Override
            public void start() {
                registration.run();
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD).setInstances(1))
                .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    @After
    public void tearDown() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    @Test
    public void circularRequestBetweenActors() throws Exception {
        long start = System.currentTimeMillis();
        Message<Object> reply = vertx.eventBus().request(ADDR_A, "outer",
                        new DeliveryOptions().setSendTimeout(20_000))
                .toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
        long cost = System.currentTimeMillis() - start;

        System.out.println("[probe] trace = " + trace);
        System.out.println("[probe] 最终应答 = " + reply.body() + "，耗时 = " + cost + "ms");
        // 判据看 B 是否拿到应答：A 的回答若排在超时之后才执行，等于没救回来
        System.out.println("[probe] 结论: " + (trace.contains("B-完成")
                ? "A 能在自己 await 期间回答 B 的回问 —— 不死锁"
                : "A 无法回答 B 的回问 —— 循环等待，只能靠 sendTimeout 解开"));
    }
}
