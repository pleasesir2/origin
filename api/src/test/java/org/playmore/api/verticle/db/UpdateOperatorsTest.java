package org.playmore.api.verticle.db;

import io.vertx.core.json.JsonObject;
import org.junit.Test;

import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.fail;

public class UpdateOperatorsTest {

    @Test
    public void underscoreKeysAreStrippedAndForeignKeysAreRejected() {
        JsonObject update = new JsonObject()
                .put("_cumulative", true)
                .put("_seq", 4)
                .put("$set", new JsonObject().put("attrVersion", 4));
        JsonObject clean = UpdateOperators.requireOperators(update);
        assertFalse(clean.containsKey("_cumulative"));
        assertFalse(clean.containsKey("_seq"));
        assertEquals(Integer.valueOf(4), clean.getJsonObject("$set").getInteger("attrVersion"));
        assertEquals(Boolean.TRUE, update.getBoolean("_cumulative"));
        assertEquals(Integer.valueOf(4), update.getInteger("_seq"));

        try {
            UpdateOperators.requireOperators(new JsonObject().put("gold", 1));
            fail("非操作符字段必须拒绝");
        } catch (IllegalArgumentException expected) {
            assertEquals(true, expected.getMessage().contains("gold"));
        }
    }

    @Test
    public void guardMissInABatchWithAnIllegalWriteIsRechecked() {
        List<BulkWriteSettlement.Decision> cleanMiss = BulkWriteSettlement.decide(2, Set.of(), Set.of(), 1L);
        assertEquals(BulkWriteSettlement.Decision.RECHECK, cleanMiss.get(0));
        assertEquals(BulkWriteSettlement.Decision.RECHECK, cleanMiss.get(1));

        List<BulkWriteSettlement.Decision> withIllegal = BulkWriteSettlement.decide(2, Set.of(1), Set.of(), 0L);
        assertEquals(BulkWriteSettlement.Decision.RECHECK, withIllegal.get(0));
        assertEquals(BulkWriteSettlement.Decision.NON_RETRYABLE, withIllegal.get(1));

        List<BulkWriteSettlement.Decision> allMatched = BulkWriteSettlement.decide(2, Set.of(), Set.of(), 2L);
        assertEquals(BulkWriteSettlement.Decision.APPLIED, allMatched.get(0));
        assertEquals(BulkWriteSettlement.Decision.APPLIED, allMatched.get(1));
    }
}
