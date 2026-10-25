package org.playmore.game.domain.logic.shared;

import io.vertx.core.json.JsonObject;
import org.junit.Test;
import org.playmore.api.db.UpdateGuardMissException;
import org.playmore.api.db.mapdb.MapDbWalStore;
import org.playmore.game.domain.logic.shared.PlayerDataBackupManager.ReplayStatus;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

public class PendingReplayTest {

    @Test
    public void guardMissKeepsTheMarkerAndSuccessClearsIt() throws Exception {
        Path dir = Path.of("target", "pending-replay-" + System.nanoTime());
        Files.createDirectories(dir);
        MapDbWalStore store = new MapDbWalStore("player_pending_replay", dir);
        try (store) {
            store.open();
            PlayerDataBackupManager manager = new PlayerDataBackupManager();
            manager.installReplayForTest(store, (roleId, update, epoch) -> {
                if (roleId == 7L) {
                    throw new UpdateGuardMissException("matched=0");
                }
            });

            JsonObject update = new JsonObject().put("$set", new JsonObject().put("gold", 4));
            assertEquals(true, manager.rememberPending(7L, update, 3L));
            assertEquals(ReplayStatus.GUARD_MISS, manager.replayPendingAsync(7L).result());
            JsonObject kept = manager.pendingRecord(7L);
            assertNotNull(kept);
            assertEquals(3L, kept.getLong("ownerEpoch").longValue());
            assertEquals(Integer.valueOf(4), kept.getJsonObject("update").getJsonObject("$set").getInteger("gold"));

            assertEquals(ReplayStatus.NONE, manager.replayPendingAsync(8L).result());

            assertEquals(true, manager.rememberPending(9L, update, 3L));
            assertEquals(ReplayStatus.APPLIED, manager.replayPendingAsync(9L).result());
            assertNull(manager.pendingRecord(9L));
            assertNotNull(manager.pendingRecord(7L));
        }
    }

    @Test
    public void wrappedGuardMissIsStillAMiss() throws Exception {
        Path dir = Path.of("target", "pending-replay-wrap-" + System.nanoTime());
        Files.createDirectories(dir);
        MapDbWalStore store = new MapDbWalStore("player_pending_replay", dir);
        try (store) {
            store.open();
            PlayerDataBackupManager manager = new PlayerDataBackupManager();
            manager.installReplayForTest(store, (roleId, update, epoch) -> {
                throw new IllegalStateException(new UpdateGuardMissException("matched=0"));
            });
            JsonObject update = new JsonObject().put("$set", new JsonObject().put("gold", 1));
            assertEquals(true, manager.rememberPending(1L, update, 2L));
            assertEquals(ReplayStatus.GUARD_MISS, manager.replayPendingAsync(1L).result());
            assertNotNull(manager.pendingRecord(1L));
        }
    }
}
