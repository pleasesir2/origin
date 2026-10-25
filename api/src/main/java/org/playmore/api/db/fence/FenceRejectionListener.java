package org.playmore.api.db.fence;

import io.vertx.core.json.JsonObject;

/**
 * fenced 写被拒后的观察回调（不进失败 WAL）。
 */
@FunctionalInterface
public interface FenceRejectionListener {

    void onRejected(String collection, JsonObject query, FencedWriteRejectedException.Reason reason);
}
