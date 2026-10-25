package org.playmore.game.domain.logic.shared;

import io.vertx.core.Vertx;
import org.junit.Test;
import org.playmore.common.util.VertxHolder;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class LoginAdmissionTest {

    @Test
    public void underCapReservesAndOfflineReturnsTheSlot() {
        LoginAdmission gate = new LoginAdmission(2, 0, 0);
        LoginAdmission.Permit first = gate.admit(1L, false);
        LoginAdmission.Permit second = gate.admit(2L, false);
        assertNotNull(first);
        assertNotNull(second);
        assertNull(gate.admit(3L, false));
        assertEquals(2, gate.occupied());

        first.commit();
        first.close();
        gate.onOnline(1L);
        assertEquals(2, gate.occupied());

        gate.onOffline();
        assertEquals(1, gate.occupied());
        assertNotNull(gate.admit(3L, false));
    }

    @Test
    public void alreadyOnlineDoesNotTakeAnotherSlot() {
        LoginAdmission gate = new LoginAdmission(1, 0, 0);
        LoginAdmission.Permit permit = gate.admit(1L, false);
        permit.commit();
        gate.onOnline(1L);

        LoginAdmission.Permit again = gate.admit(1L, true);
        again.commit();
        again.close();
        assertEquals(1, gate.occupied());
        assertNull(gate.admit(2L, false));
    }

    @Test
    public void fullQueueHandsTheSlotToTheWaiter() throws Exception {
        Vertx vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        try {
            LoginAdmission gate = new LoginAdmission(1, 4, 1_000);
            LoginAdmission.Permit held = gate.admit(1L, false);
            assertNotNull(held);

            Thread releaser = new Thread(() -> {
                try {
                    Thread.sleep(40);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                held.close();
            });
            releaser.start();

            LoginAdmission.Permit waited = gate.admit(2L, false);
            releaser.join(2_000);
            assertNotNull(waited);
            assertEquals(1, gate.occupied());
            waited.close();
            assertEquals(0, gate.occupied());
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void queueTimeoutRejectsWithoutLeakingTheSlot() throws Exception {
        Vertx vertx = Vertx.vertx();
        VertxHolder.init(vertx);
        try {
            LoginAdmission gate = new LoginAdmission(1, 2, 30);
            LoginAdmission.Permit held = gate.admit(1L, false);
            assertNotNull(held);
            long start = System.nanoTime();
            assertNull(gate.admit(2L, false));
            assertTrue(System.nanoTime() - start >= 20_000_000L);
            assertEquals(1, gate.occupied());
            assertEquals(0, gate.queued());
            held.close();
            assertEquals(0, gate.occupied());
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }
}
