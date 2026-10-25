package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.proto.ServerType;

import java.util.EnumMap;
import java.util.Map;

/** 统一的请求级路由工厂。 */
public final class RpcRoutes {
    private static final Map<ServerType, InvocationRoute> ANY_ROUTES;
    private static final Map<ServerType, InvocationRoute> ALL_ROUTES;

    static {
        EnumMap<ServerType, InvocationRoute> any = new EnumMap<>(ServerType.class);
        EnumMap<ServerType, InvocationRoute> all = new EnumMap<>(ServerType.class);
        for (ServerType type : ServerType.values()) {
            if (type != ServerType.SERVER_TYPE_UNSPECIFIED && type != ServerType.UNRECOGNIZED) {
                ServiceSelector selector = ServiceSelector.of(type);
                any.put(type, new InvocationRoute(selector, RouteMode.ANY, null, null));
                all.put(type, new InvocationRoute(selector, RouteMode.ALL, null, null));
            }
        }
        ANY_ROUTES = Map.copyOf(any);
        ALL_ROUTES = Map.copyOf(all);
    }

    private RpcRoutes() {
    }

    public static InvocationRoute any(ServerType serverType) {
        return requireCached(ANY_ROUTES, serverType);
    }

    public static InvocationRoute direct(ServerType serverType, int serverId) {
        return new InvocationRoute(ServiceSelector.of(serverType), RouteMode.DIRECT, serverId, null);
    }

    public static InvocationRoute all(ServerType serverType) {
        return requireCached(ALL_ROUTES, serverType);
    }

    public static InvocationRoute any(ServerType serverType, String group, String version,
                                      Map<String, String> tags, String affinity) {
        return route(serverType, RouteMode.ANY, null, group, version, tags, affinity);
    }

    public static InvocationRoute direct(ServerType serverType, int serverId, String group,
                                         String version, Map<String, String> tags, String affinity) {
        return route(serverType, RouteMode.DIRECT, serverId, group, version, tags, affinity);
    }

    public static InvocationRoute all(ServerType serverType, String group, String version,
                                      Map<String, String> tags) {
        return route(serverType, RouteMode.ALL, null, group, version, tags, null);
    }

    private static InvocationRoute requireCached(Map<ServerType, InvocationRoute> routes, ServerType type) {
        InvocationRoute route = routes.get(type);
        if (route == null) {
            throw new IllegalArgumentException("非法 serverType: " + type);
        }
        return route;
    }

    private static InvocationRoute route(ServerType type, RouteMode mode, Integer target,
                                         String group, String version, Map<String, String> tags,
                                         String affinity) {
        ServiceSelector selector = new ServiceSelector(type, new ServiceGroup(group),
                version == null || version.isBlank() ? null : new ServiceVersion(version),
                RouteTags.fromStrings(tags));
        return new InvocationRoute(selector, mode, target,
                affinity == null || affinity.isBlank() ? null : new AffinityKey(affinity));
    }
}
