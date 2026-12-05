package org.playmore.common.attr;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;

/**
 * 属性文档的版本守卫查询。增量只认新布局 {@link #SCHEMA}。
 * 迁移是否完成看 {@code attrSchema}，不看 {@code attrVersion}。
 */
public final class AttrPersistQuery {

    /** 当前键控布局。创角、整替、迁移成功都写这个值。 */
    public static final int SCHEMA = 2;

    /**
     * 坏档。迁移查询排除它，避免每次存档再撞同一份无法转换的文档。
     */
    public static final int SCHEMA_BLOCKED = -1;

    private AttrPersistQuery() {
    }

    /**
     * {@code attrVersion &lt; 本批}，并覆盖字段缺失和 null。
     * {@code ownerEpoch > 0} 时每个分支都带上代际。
     * 顶层带 {@code attrSchema = SCHEMA}，增量不能落到旧布局上。
     */
    public static JsonObject versionGuarded(Object id, JsonObject update, long ownerEpoch) {
        JsonObject query = new JsonObject().put("_id", id).put("attrSchema", SCHEMA);
        if (ownerEpoch > 0) {
            query.put("ownerEpoch", ownerEpoch);
        }
        JsonObject set = update == null ? null : update.getJsonObject("$set");
        Long attrVersion = jsonLong(set, "attrVersion");
        if (attrVersion != null) {
            JsonObject ltBranch = new JsonObject()
                    .put("attrVersion", new JsonObject().put("$lt", attrVersion));
            JsonObject missingBranch = new JsonObject()
                    .put("attrVersion", new JsonObject().put("$exists", false));
            JsonObject nullBranch = new JsonObject()
                    .put("attrVersion", null);
            if (ownerEpoch > 0) {
                ltBranch.put("ownerEpoch", ownerEpoch);
                missingBranch.put("ownerEpoch", ownerEpoch);
                nullBranch.put("ownerEpoch", ownerEpoch);
            }
            query.put("$or", new JsonArray().add(ltBranch).add(missingBranch).add(nullBranch));
        }
        return query;
    }

    /**
     * 迁移只打尚未完成布局、且没有被标成坏档的文档。
     */
    public static JsonObject migrationGuarded(Object id, long ownerEpoch) {
        JsonObject query = new JsonObject()
                .put("_id", id)
                .put("attrSchema", new JsonObject()
                        .put("$nin", new JsonArray().add(SCHEMA).add(SCHEMA_BLOCKED)));
        if (ownerEpoch > 0) {
            query.put("ownerEpoch", ownerEpoch);
        }
        return query;
    }

    /** 从守卫查询里读出 {@code attrVersion.$lt}。 */
    public static Long guardedAttrVersion(JsonObject query) {
        if (query == null) {
            return null;
        }
        Long direct = jsonLong(query.getJsonObject("attrVersion"), "$lt");
        if (direct != null) {
            return direct;
        }
        JsonArray orBranches = query.getJsonArray("$or");
        if (orBranches == null) {
            return null;
        }
        for (int i = 0; i < orBranches.size(); i++) {
            Object elem = orBranches.getValue(i);
            if (elem instanceof JsonObject branch) {
                Long lt = jsonLong(branch.getJsonObject("attrVersion"), "$lt");
                if (lt != null) {
                    return lt;
                }
            }
        }
        return null;
    }

    /** 缺失或不是数字时返回 null。Mongo 往返后的小整数常常是 Integer。 */
    public static Long jsonLong(JsonObject obj, String key) {
        if (obj == null || key == null) {
            return null;
        }
        Object value = obj.getValue(key);
        if (value instanceof Number number) {
            return number.longValue();
        }
        return null;
    }
}
