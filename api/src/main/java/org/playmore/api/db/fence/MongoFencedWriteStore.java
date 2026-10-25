package org.playmore.api.db.fence;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.ext.mongo.MongoClientUpdateResult;
import org.playmore.common.lock.FencingToken;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.LockMetric;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Mongo 首发 {@link FencedWriteStore}。
 */
public final class MongoFencedWriteStore implements FencedWriteStore {

    private final MongoClient mongo;
    private final FenceRejectionListener listener;

    public MongoFencedWriteStore(MongoClient mongo, FenceRejectionListener listener) {
        this.mongo = Objects.requireNonNull(mongo, "mongo");
        this.listener = listener;
    }

    @Override
    public Future<FencedWriteResult> update(FencedWriteRequest request) {
        JsonObject query = request.fenced() && request.token() != null
                ? MongoFenceFilter.withToken(request.query(), request.token())
                : request.query();
        return mongo.updateCollection(request.collection(), query, request.update())
                .compose(result -> classify(request, result));
    }

    @Override
    public Future<FencedBulkResult> bulkUpdate(List<FencedWriteRequest> requests) {
        List<Future<FencedWriteResult>> futures = new ArrayList<>(requests.size());
        for (FencedWriteRequest request : requests) {
            futures.add(update(request));
        }
        return Future.all(futures).map(cf -> {
            int accepted = 0;
            int rejected = 0;
            List<FencedWriteResult> results = new ArrayList<>(requests.size());
            for (int i = 0; i < requests.size(); i++) {
                FencedWriteResult one = cf.resultAt(i);
                results.add(one);
                if (one.accepted()) {
                    accepted++;
                } else {
                    rejected++;
                }
            }
            return new FencedBulkResult(accepted, rejected, results);
        });
    }

    private Future<FencedWriteResult> classify(FencedWriteRequest request, MongoClientUpdateResult result) {
        long matched = result == null ? 0L : result.getDocMatched();
        if (matched > 0 || !request.fenced()) {
            return Future.succeededFuture(FencedWriteResult.ok(matched));
        }
        FencingToken token = request.token();
        JsonObject fields = new JsonObject()
                .put("ownerEpoch", 1)
                .put("lastPermitSeq", 1)
                .put("lockLeaseAt", 1)
                .put("businessVersion", 1);
        return mongo.findOne(request.collection(), request.query(), fields)
                .map(doc -> {
                    FencedWriteRejectedException.Reason reason = MongoFenceFilter.classify(doc, token);
                    MetricsManager.increment(LockMetric.STORE_FENCE_REJECTED_TOTAL, "reason", reason.name());
                    if (listener != null) {
                        listener.onRejected(request.collection(), request.query(), reason);
                    }
                    return FencedWriteResult.rejected(reason);
                });
    }
}
