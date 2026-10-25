package org.playmore.api.lock;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.ThreadingModel;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.DeliveryOptions;
import org.junit.After;
import org.junit.Test;
import org.playmore.common.lock.LockContexts;
import org.playmore.common.lock.LockKeyDigest;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.lock.LockScopeId;
import org.playmore.common.lock.LockScopeSnapshot;
import org.playmore.common.transport.lock.LockContextHeaders;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class LockContextEventBusPropagationTest {

    private Vertx vertx;

    @After
    public void tearDown() throws Exception {
        LockContexts.clear();
        if (vertx != null) {
            CountDownLatch latch = new CountDownLatch(1);
            vertx.close().onComplete(ar -> latch.countDown());
            latch.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void requestCarriesLocalRefSendDoesNot() throws Exception {
        LockPropagation prop = hint();
        LockContexts.activate(prop);
        DeliveryOptions requestOpts = new DeliveryOptions();
        LockHeaderCodec.inject(requestOpts);
        assertNotNull(requestOpts.getHeaders().get(LockContextHeaders.LOCAL_REF));

        DeliveryOptions sendOpts = new DeliveryOptions();
        assertNull(sendOpts.getHeaders() == null ? null : sendOpts.getHeaders().get(LockContextHeaders.LOCAL_REF));

        LockPropagation taken = LockHeaderCodec.take(requestOpts.getHeaders());
        assertEquals(prop.scopeId(), taken.scopeId());
        LockContexts.clear();
    }

    @Test
    public void requestDeliveredToOtherContextRestoresLock() throws Exception {
        vertx = Vertx.vertx();
        AtomicReference<String> seen = new AtomicReference<>();
        await(vertx.deployVerticle(new AbstractVerticle() {
            @Override
            public void start() {
                vertx.eventBus().consumer("lock-echo", msg -> {
                    LockPropagation current = LockContexts.current();
                    seen.set(current == null ? "none" : current.scopeId().toLogString());
                    LockPropagation restored = LockHeaderCodec.take(msg.headers());
                    if (restored != null) {
                        LockContexts.activate(restored);
                        seen.set(restored.scopeId().toLogString());
                    }
                    msg.reply(seen.get());
                });
            }
        }, new DeploymentOptions().setThreadingModel(ThreadingModel.VIRTUAL_THREAD)));

        LockPropagation prop = hint();
        LockContexts.activate(prop);
        DeliveryOptions options = new DeliveryOptions();
        LockHeaderCodec.inject(options);
        String body = await(vertx.eventBus().<String>request("lock-echo", "x", options).map(m -> m.body()));
        assertEquals(prop.scopeId().toLogString(), body);
        assertFalse(body.isEmpty());
    }

    private static LockPropagation hint() {
        LockScopeId id = new LockScopeId(8L, 1L, 2L);
        return new LockPropagation(new LockScopeSnapshot(
                id, new byte[0], "player.command", LockKeyDigest.of("ee"),
                LockScopeSnapshot.Mode.HINT_ONLY), 1L, 0);
    }

    private static <T> T await(Future<T> future) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<T> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        future.onComplete(ar -> {
            if (ar.succeeded()) {
                result.set(ar.result());
            } else {
                error.set(ar.cause());
            }
            latch.countDown();
        });
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
        return result.get();
    }
}
