package org.playmore.common.transport.grpc.router;

/** 稳定的路由标签键。 */
public record RouteTagKey(String value) {
    public RouteTagKey {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("路由标签键不能为空");
        }
        value = value.trim();
        if (value.contains("=")) {
            throw new IllegalArgumentException("路由标签键不能包含 '=': " + value);
        }
    }
}
