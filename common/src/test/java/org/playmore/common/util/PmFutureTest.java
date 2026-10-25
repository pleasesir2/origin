package org.playmore.common.util;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Context;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * {@link PmFuture} 把 Vert.x 4.5 吞掉的超时重新抛出，同时保留 Future.timeout 的队列归还。
 */
public class PmFutureTest {

    private Vertx vertx;

    @Before
    public void setUp() {
        vertx = Vertx.vertx();
    }

    @After
    public void tearDown() throws Exception {
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @Test
    public void timeoutIsRethrownAndTheQueueKeepsMoving() throws Exception {
        Context context = virtualContext();
        AtomicReference<Throwable> caught = new AtomicReference<>();
        CountDownLatch handlerDone = new CountDownLatch(1);
        context.runOnContext(v -> {
            try {
                PmFuture.await(Promise.<String>promise().future(), 80, TimeUnit.MILLISECONDS);
            } catch (Throwable error) {
                caught.set(error);
            } finally {
                handlerDone.countDown();
            }
        });
        assertTrue(handlerDone.await(3, TimeUnit.SECONDS));
        assertTrue("超时应重新抛出 TimeoutException，实际: " + caught.get(),
                caught.get() instanceof TimeoutException);

        CountDownLatch next = new CountDownLatch(1);
        context.runOnContext(v -> next.countDown());
        assertTrue("Future.timeout 唤醒后上下文应继续调度", next.await(2, TimeUnit.SECONDS));
    }

    @Test
    public void successfulNullIsReturned() throws Exception {
        Context context = virtualContext();
        AtomicReference<Object> result = new AtomicReference<>("unset");
        CountDownLatch done = new CountDownLatch(1);
        context.runOnContext(v -> {
            try {
                result.set(PmFuture.await(Future.<Void>succeededFuture(null)));
            } catch (Throwable error) {
                result.set(error);
            } finally {
                done.countDown();
            }
        });
        assertTrue(done.await(3, TimeUnit.SECONDS));
        assertNull(result.get());
    }

    @Test
    public void ordinaryFailurePropagates() throws Exception {
        Context context = virtualContext();
        IllegalStateException failure = new IllegalStateException("boom");
        AtomicReference<Throwable> caught = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        context.runOnContext(v -> {
            try {
                PmFuture.await(Future.failedFuture(failure));
            } catch (Throwable error) {
                caught.set(error);
            } finally {
                done.countDown();
            }
        });
        assertTrue(done.await(3, TimeUnit.SECONDS));
        assertSame(failure, caught.get());
    }

    private Context virtualContext() throws Exception {
        CompletableFuture<Context> started = new CompletableFuture<>();
        vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                started.complete(context);
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD))
                .onFailure(started::completeExceptionally);
        return started.get(5, TimeUnit.SECONDS);
    }
}
