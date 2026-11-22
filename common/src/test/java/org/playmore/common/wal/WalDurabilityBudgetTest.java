package org.playmore.common.wal;

import org.junit.Test;

import static org.junit.Assert.assertTrue;

public class WalDurabilityBudgetTest {

    @Test
    public void outerTimeoutCoversInnerAndShutdownFitsKillBudget() {
        long[] chain = {
                WalDurabilityBudget.CHECKPOINT_AWAIT_MS,
                WalDurabilityBudget.DOMAIN_SHUTDOWN_MS,
                WalDurabilityBudget.ACTOR_DRAIN_MS,
                WalDurabilityBudget.COMPONENT_STOP_MS
        };
        for (int i = 1; i < chain.length; i++) {
            assertTrue(chain[i - 1] < chain[i]);
        }
        assertTrue(WalDurabilityBudget.PLAYER_SAVE_ALL_MS
                + WalDurabilityBudget.COMPONENT_STOP_MS
                + WalDurabilityBudget.VERTX_CLOSE_MS
                < WalDurabilityBudget.SHUTDOWN_TOTAL_MS);
    }
}
