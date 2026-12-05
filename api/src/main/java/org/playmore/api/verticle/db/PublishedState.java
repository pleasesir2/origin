package org.playmore.api.verticle.db;

import io.vertx.core.json.JsonObject;

/**
 * 回读已发布文档时的固定投影。守卫要同时看到版本、代际和布局，少一列就会把已落库判成待迁移。
 */
public final class PublishedState {

    private PublishedState() {
    }

    public static JsonObject projection() {
        return new JsonObject()
                .put("attrVersion", 1)
                .put("ownerEpoch", 1)
                .put("attrSchema", 1)
                .put("lastPermitSeq", 1)
                .put("lockLeaseAt", 1)
                .put("businessVersion", 1);
    }

    /** EventBus findOne 回包 {@code {found, doc}}。没找到时返回 null。 */
    public static JsonObject docOf(JsonObject body) {
        if (body == null || !Boolean.TRUE.equals(body.getBoolean("found"))) {
            return null;
        }
        return body.getJsonObject("doc");
    }
}
