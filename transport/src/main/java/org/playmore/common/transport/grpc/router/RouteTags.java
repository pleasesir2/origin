package org.playmore.common.transport.grpc.router;

import java.util.LinkedHashMap;
import java.util.Map;

/** 不可变路由标签集合。 */
public record RouteTags(Map<RouteTagKey, String> values) {
    public static final RouteTags EMPTY = new RouteTags(Map.of());

    public RouteTags {
        if (values == null || values.isEmpty()) {
            values = Map.of();
        } else {
            LinkedHashMap<RouteTagKey, String> copy = new LinkedHashMap<>();
            values.forEach((key, value) -> {
                if (key == null || value == null || value.isBlank()) {
                    throw new IllegalArgumentException("路由标签键和值不能为空");
                }
                copy.put(key, value.trim());
            });
            values = Map.copyOf(copy);
        }
    }

    public static RouteTags fromStrings(Map<String, String> values) {
        if (values == null || values.isEmpty()) {
            return EMPTY;
        }
        LinkedHashMap<RouteTagKey, String> tags = new LinkedHashMap<>();
        values.forEach((key, value) -> tags.put(new RouteTagKey(key), value));
        return new RouteTags(tags);
    }

    public Map<String, String> toStrings() {
        LinkedHashMap<String, String> result = new LinkedHashMap<>();
        values.forEach((key, value) -> result.put(key.value(), value));
        return Map.copyOf(result);
    }
}
