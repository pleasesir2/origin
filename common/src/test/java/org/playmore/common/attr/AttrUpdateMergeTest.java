package org.playmore.common.attr;

import io.vertx.core.json.JsonObject;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class AttrUpdateMergeTest {

    @Test
    public void setRemovesSamePathFromUnset() {
        JsonObject older = new JsonObject()
                .put("$unset", new JsonObject().put("items.k3", "").put("items.k3.n", ""));
        JsonObject newer = new JsonObject()
                .put("$set", new JsonObject().put("items.k3", new JsonObject().put("n", 1)));
        JsonObject merged = AttrUpdateMerge.merge(older, newer);
        assertNull(merged.getJsonObject("$unset"));
        assertEquals(1, merged.getJsonObject("$set").getJsonObject("items.k3").getInteger("n").intValue());
    }

    @Test
    public void newerUnsetStillRemovesOlderSet() {
        JsonObject older = new JsonObject()
                .put("$set", new JsonObject().put("items.k3", new JsonObject().put("n", 1)));
        JsonObject newer = new JsonObject()
                .put("$unset", new JsonObject().put("items.k3", ""));
        JsonObject merged = AttrUpdateMerge.merge(older, newer);
        assertNull(merged.getJsonObject("$set"));
        assertTrue(merged.getJsonObject("$unset").containsKey("items.k3"));
    }
}
