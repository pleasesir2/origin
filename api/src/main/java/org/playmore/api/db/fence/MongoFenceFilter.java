package org.playmore.api.db.fence;

import io.vertx.core.json.JsonObject;
import org.playmore.common.lock.FencingToken;

/**
 * 把 fencing 条件并入 Mongo query（docs/refactor/52 §10.5）。
 */
public final class MongoFenceFilter {

    private MongoFenceFilter() {
    }

    public static JsonObject withActorEpoch(JsonObject query, long ownerEpoch) {
        JsonObject q = query == null ? new JsonObject() : query.copy();
        if (ownerEpoch > 0) {
            q.put("ownerEpoch", ownerEpoch);
        }
        return q;
    }

    public static JsonObject withToken(JsonObject query, FencingToken token) {
        JsonObject q = query == null ? new JsonObject() : query.copy();
        if (token == null) {
            return q;
        }
        q.put("ownerEpoch", token.ownerEpoch());
        q.put("lastPermitSeq", new JsonObject().put("$lte", token.permitSeq()));
        return q;
    }

    public static FencedWriteRejectedException.Reason classify(JsonObject stored, FencingToken expected) {
        if (stored == null) {
            return FencedWriteRejectedException.Reason.DOCUMENT_MISSING;
        }
        if (expected == null) {
            return FencedWriteRejectedException.Reason.UNKNOWN;
        }
        Long epoch = stored.getLong("ownerEpoch");
        if (epoch != null && epoch != expected.ownerEpoch()) {
            return FencedWriteRejectedException.Reason.EPOCH_STALE;
        }
        Long permit = stored.getLong("lastPermitSeq");
        if (permit != null && permit > expected.permitSeq()) {
            return FencedWriteRejectedException.Reason.PERMIT_STALE;
        }
        return FencedWriteRejectedException.Reason.UNKNOWN;
    }
}
