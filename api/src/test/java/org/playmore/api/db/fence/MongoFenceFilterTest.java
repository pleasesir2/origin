package org.playmore.api.db.fence;

import io.vertx.core.json.JsonObject;
import org.junit.Test;
import org.playmore.common.lock.FencingToken;
import org.playmore.common.lock.LockScopeId;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class MongoFenceFilterTest {

    @Test
    public void withActorEpochCopiesAndSets() {
        JsonObject query = new JsonObject().put("_id", 7L);
        JsonObject fenced = MongoFenceFilter.withActorEpoch(query, 3L);
        assertEquals(7L, fenced.getLong("_id").longValue());
        assertEquals(3L, fenced.getLong("ownerEpoch").longValue());
        assertFalse(query.containsKey("ownerEpoch"));
    }

    @Test
    public void classifyMissingDocument() {
        assertEquals(FencedWriteRejectedException.Reason.DOCUMENT_MISSING,
                MongoFenceFilter.classify(null, token(2L, 1L)));
    }

    @Test
    public void classifyEpochStale() {
        JsonObject stored = new JsonObject().put("ownerEpoch", 9L);
        assertEquals(FencedWriteRejectedException.Reason.EPOCH_STALE,
                MongoFenceFilter.classify(stored, token(3L, 1L)));
    }

    @Test
    public void classifyPermitStale() {
        JsonObject stored = new JsonObject().put("ownerEpoch", 3L).put("lastPermitSeq", 8L);
        assertEquals(FencedWriteRejectedException.Reason.PERMIT_STALE,
                MongoFenceFilter.classify(stored, token(3L, 4L)));
    }

    @Test
    public void withTokenAddsEpochAndPermitLte() {
        JsonObject q = MongoFenceFilter.withToken(new JsonObject().put("_id", 1L), token(5L, 12L));
        assertEquals(5L, q.getLong("ownerEpoch").longValue());
        assertTrue(q.getJsonObject("lastPermitSeq").containsKey("$lte"));
        assertEquals(12L, q.getJsonObject("lastPermitSeq").getLong("$lte").longValue());
    }

    private static FencingToken token(long epoch, long permit) {
        return new FencingToken(new LockScopeId(1L, epoch, 1L), permit, epoch, Long.MAX_VALUE);
    }
}
