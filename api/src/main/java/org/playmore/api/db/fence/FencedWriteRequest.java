package org.playmore.api.db.fence;

import io.vertx.core.json.JsonObject;
import org.playmore.common.lock.FencingToken;

/**
 * 单条 fenced 写请求。
 */
public record FencedWriteRequest(
        String collection,
        JsonObject query,
        JsonObject update,
        FencingToken token,
        boolean fenced) {

    public FencedWriteRequest(String collection, JsonObject query, JsonObject update, FencingToken token) {
        this(collection, query, update, token, token != null);
    }
}
