package org.playmore.api.db.fence;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.ext.mongo.UpdateOptions;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.LockMetric;

import java.util.Objects;

/**
 * Owner lease：{@code $currentDate} 写 {@code lockLeaseAt}（docs/refactor/52 §10.4）。
 */
public final class MongoOwnerLeaseStore {

    private final MongoClient mongo;
    private final String collection;

    public MongoOwnerLeaseStore(MongoClient mongo, String collection) {
        this.mongo = Objects.requireNonNull(mongo, "mongo");
        this.collection = collection;
    }

    public Future<Boolean> acquire(Object id, long ownerEpoch, long ttlMillis) {
        JsonObject query = new JsonObject().put("_id", id);
        JsonObject update = new JsonObject()
                .put("$set", new JsonObject().put("ownerEpoch", ownerEpoch).put("lockLeaseTtlMillis", ttlMillis))
                .put("$currentDate", new JsonObject().put("lockLeaseAt", true));
        return mongo.updateCollectionWithOptions(collection, query, update, new UpdateOptions().setUpsert(true))
                .map(result -> {
                    boolean ok = result != null;
                    if (ok) {
                        MetricsManager.increment(LockMetric.STORE_LEASE_TOTAL, "op", "acquire");
                    }
                    return ok;
                });
    }

    public Future<Boolean> renew(Object id, long ownerEpoch) {
        JsonObject query = new JsonObject().put("_id", id).put("ownerEpoch", ownerEpoch);
        JsonObject update = new JsonObject()
                .put("$currentDate", new JsonObject().put("lockLeaseAt", true));
        return mongo.updateCollection(collection, query, update)
                .map(result -> {
                    boolean ok = result != null && result.getDocMatched() > 0;
                    if (!ok) {
                        MetricsManager.increment(LockMetric.STORE_RENEW_FAILURE_TOTAL);
                    }
                    return ok;
                });
    }

    public Future<Boolean> release(Object id, long ownerEpoch) {
        JsonObject query = new JsonObject().put("_id", id).put("ownerEpoch", ownerEpoch);
        JsonObject update = new JsonObject()
                .put("$unset", new JsonObject().put("lockLeaseAt", "").put("lockLeaseTtlMillis", ""));
        return mongo.updateCollection(collection, query, update)
                .map(result -> result != null && result.getDocMatched() > 0);
    }
}
