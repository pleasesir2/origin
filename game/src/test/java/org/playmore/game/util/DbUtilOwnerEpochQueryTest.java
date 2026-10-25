package org.playmore.game.util;

import io.vertx.core.json.JsonObject;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class DbUtilOwnerEpochQueryTest {

    @Test
    public void epochAddedWhenPositive() {
        JsonObject update = new JsonObject().put("$set", new JsonObject().put("gold", 3L));
        JsonObject q = DbUtil.roleVersionGuardedQuery(9L, update, 12L);
        assertEquals(Long.valueOf(9L), q.getLong("_id"));
        assertEquals(Long.valueOf(12L), q.getLong("ownerEpoch"));
        assertFalse(q.containsKey("gold"));
    }

    @Test
    public void epochSkippedWhenNotActivated() {
        JsonObject q = DbUtil.roleVersionGuardedQuery(9L, null, 0L);
        assertFalse(q.containsKey("ownerEpoch"));
    }
}
