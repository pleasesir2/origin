package org.playmore.api.verticle.db;

import io.vertx.core.json.JsonObject;

import java.util.ArrayList;
import java.util.List;

/**
 * 交给 Mongo 驱动前的唯一出口。更新文档的顶层只能是操作符。
 * 以 {@code _} 开头的键是旧消息遗留的控制字段，从返回的副本里剥掉；其余非 {@code $} 键直接拒绝。
 * 不修改调用方传入的对象。
 */
public final class UpdateOperators {

    private UpdateOperators() {
    }

    public static JsonObject requireOperators(JsonObject update) {
        JsonObject body = update == null ? new JsonObject() : update.copy();
        List<String> foreign = null;
        for (String key : body.fieldNames()) {
            if (key.startsWith("$")) {
                continue;
            }
            if (foreign == null) {
                foreign = new ArrayList<>(2);
            }
            foreign.add(key);
        }
        if (foreign == null) {
            return body;
        }
        for (String key : foreign) {
            if (!key.isEmpty() && key.charAt(0) == '_') {
                body.remove(key);
                continue;
            }
            throw new IllegalArgumentException("update 含非操作符字段: " + key);
        }
        return body;
    }
}
