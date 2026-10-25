package org.playmore.game.util;

import io.vertx.core.json.JsonObject;

/**
 * 玩家存档查询条件：角色文档主键，以及 Owner 代际条件。
 */
public final class DbUtil {

    private DbUtil() {
    }

    /**
     * 角色文档主键。
     */
    public static JsonObject toDocument(long roleId) {
        return new JsonObject().put("_id", roleId);
    }

    /**
     * 增量存档查询条件，叠加 Owner 激活代际 fence。
     * {@code ownerEpoch <= 0} 时不加条件。
     */
    public static JsonObject roleVersionGuardedQuery(long roleId, JsonObject update, long ownerEpoch) {
        JsonObject query = new JsonObject().put("_id", roleId);
        if (ownerEpoch > 0) {
            query.put("ownerEpoch", ownerEpoch);
        }
        return query;
    }
}
