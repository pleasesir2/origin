package org.playmore.common.attr;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;

import java.util.ArrayList;
import java.util.List;

/**
 * 合并两份只含 {@code $set}/{@code $unset} 的增量更新。
 * <p>
 * 非累计调用方做深度合并：子路径 {@code $set} 写进父路径的值里。
 * 父路径已经在 {@code $unset} 下又出现子路径 {@code $set} 时直接抛异常。
 * 累计存档（后到的整份已经包含先到的字段）不走这里，由调用方整份替换。
 */
public final class AttrUpdateMerge {

    private AttrUpdateMerge() {
    }

    public static JsonObject merge(JsonObject older, JsonObject newer) {
        if (older == null) {
            return newer == null ? new JsonObject() : newer.copy();
        }
        if (newer == null) {
            return older;
        }
        apply(older, newer);
        return older;
    }

    private static void apply(JsonObject base, JsonObject incoming) {
        JsonObject incSet = incoming.getJsonObject("$set");
        JsonObject incUnset = incoming.getJsonObject("$unset");
        if (incSet != null) {
            for (String key : incSet.fieldNames()) {
                if (unsetCovers(base.getJsonObject("$unset"), key) || unsetCovers(incUnset, key)) {
                    throw new IllegalStateException("父路径已 $unset，不能再 $set 子路径: " + key);
                }
            }
        }
        if (incSet != null && !incSet.isEmpty()) {
            JsonObject set = base.getJsonObject("$set");
            if (set == null) {
                set = new JsonObject();
                base.put("$set", set);
            }
            JsonObject unset = base.getJsonObject("$unset");
            for (String key : new ArrayList<>(incSet.fieldNames())) {
                writeSet(set, key, copy(incSet.getValue(key)));
                forgetUnset(base, unset, key);
                unset = base.getJsonObject("$unset");
            }
            if (set.isEmpty()) {
                base.remove("$set");
            }
        }
        if (incUnset != null && !incUnset.isEmpty()) {
            JsonObject set = base.getJsonObject("$set");
            JsonObject unset = base.getJsonObject("$unset");
            if (unset == null) {
                unset = new JsonObject();
                base.put("$unset", unset);
            }
            for (String key : incUnset.fieldNames()) {
                dropChildren(set, key);
                dropChildren(unset, key);
                if (set != null) {
                    set.remove(key);
                }
                unset.remove(key);
                if (!absorbUnsetIntoParent(set, key)) {
                    unset.put(key, "");
                }
            }
            if (set != null && set.isEmpty()) {
                base.remove("$set");
            }
            if (unset.isEmpty()) {
                base.remove("$unset");
            }
        }
    }

    /** {@code $set} 写上的路径从 {@code $unset} 里去掉，避免同一路径两个操作符并存。 */
    private static void forgetUnset(JsonObject base, JsonObject unset, String key) {
        if (unset == null || unset.isEmpty()) {
            return;
        }
        unset.remove(key);
        dropChildren(unset, key);
        if (unset.isEmpty()) {
            base.remove("$unset");
        }
    }

    /** 子路径写进已有的父对象；没有父对象时保留点路径，并丢掉被它盖住的子路径。 */
    private static void writeSet(JsonObject set, String key, Object value) {
        String parent = parentPath(key);
        while (parent != null) {
            if (set.containsKey(parent)) {
                Object parentValue = set.getValue(parent);
                if (!(parentValue instanceof JsonObject obj)) {
                    throw new IllegalStateException("父路径 $set 不是对象，不能写入子路径: " + key);
                }
                putDotted(obj, key.substring(parent.length() + 1), value);
                set.remove(key);
                dropChildren(set, key);
                return;
            }
            parent = parentPath(parent);
        }
        dropChildren(set, key);
        set.remove(key);
        set.put(key, value);
    }

    private static void putDotted(JsonObject obj, String relative, Object value) {
        int dot = relative.indexOf('.');
        if (dot < 0) {
            if (value instanceof JsonObject incoming && obj.getValue(relative) instanceof JsonObject current) {
                mergeObject(current, incoming);
            } else {
                obj.put(relative, value);
            }
            return;
        }
        String head = relative.substring(0, dot);
        Object child = obj.getValue(head);
        JsonObject childObj;
        if (child instanceof JsonObject existing) {
            childObj = existing;
        } else {
            childObj = new JsonObject();
            obj.put(head, childObj);
        }
        putDotted(childObj, relative.substring(dot + 1), value);
    }

    private static void mergeObject(JsonObject base, JsonObject incoming) {
        for (String key : incoming.fieldNames()) {
            Object value = incoming.getValue(key);
            if (value instanceof JsonObject inc && base.getValue(key) instanceof JsonObject cur) {
                mergeObject(cur, inc);
            } else {
                base.put(key, copy(value));
            }
        }
    }

    private static boolean absorbUnsetIntoParent(JsonObject set, String key) {
        if (set == null) {
            return false;
        }
        String parent = parentPath(key);
        while (parent != null) {
            Object parentValue = set.getValue(parent);
            if (parentValue instanceof JsonObject obj) {
                removeDotted(obj, key.substring(parent.length() + 1));
                return true;
            }
            parent = parentPath(parent);
        }
        return false;
    }

    private static void removeDotted(JsonObject obj, String relative) {
        int dot = relative.indexOf('.');
        if (dot < 0) {
            obj.remove(relative);
            return;
        }
        Object child = obj.getValue(relative.substring(0, dot));
        if (child instanceof JsonObject childObj) {
            removeDotted(childObj, relative.substring(dot + 1));
        }
    }

    private static boolean unsetCovers(JsonObject unset, String key) {
        if (unset == null || unset.isEmpty()) {
            return false;
        }
        String parent = parentPath(key);
        while (parent != null) {
            if (unset.containsKey(parent)) {
                return true;
            }
            parent = parentPath(parent);
        }
        return false;
    }

    /** 丢掉被整段写入盖住的子路径，不动父路径。 */
    private static void dropChildren(JsonObject doc, String key) {
        if (doc == null || doc.isEmpty()) {
            return;
        }
        String prefix = key + ".";
        List<String> drop = new ArrayList<>();
        for (String existing : doc.fieldNames()) {
            if (existing.startsWith(prefix)) {
                drop.add(existing);
            }
        }
        for (String existing : drop) {
            doc.remove(existing);
        }
    }

    private static String parentPath(String key) {
        int dot = key.lastIndexOf('.');
        return dot < 0 ? null : key.substring(0, dot);
    }

    private static Object copy(Object value) {
        if (value instanceof JsonObject obj) {
            return obj.copy();
        }
        if (value instanceof JsonArray array) {
            return array.copy();
        }
        return value;
    }
}
