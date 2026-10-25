package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.proto.RouteScope;

/** RPC 调用意图。 */
public enum RouteMode {
    ANY(RouteScope.ROUTE_SCOPE_ONE),
    DIRECT(RouteScope.ROUTE_SCOPE_DIRECT),
    ALL(RouteScope.ROUTE_SCOPE_ALL);

    private final RouteScope scope;

    RouteMode(RouteScope scope) {
        this.scope = scope;
    }

    public RouteScope scope() {
        return scope;
    }

    public static RouteMode fromProto(RouteScope scope) {
        return switch (scope) {
            case ROUTE_SCOPE_ONE -> ANY;
            case ROUTE_SCOPE_DIRECT -> DIRECT;
            case ROUTE_SCOPE_ALL -> ALL;
            default -> throw new IllegalArgumentException("非法 route scope: " + scope);
        };
    }
}
