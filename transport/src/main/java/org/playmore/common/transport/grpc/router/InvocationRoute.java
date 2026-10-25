package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.proto.RpcRouteMeta;

/** 单次调用的不可变路由意图。 */
public record InvocationRoute(ServiceSelector selector, RouteMode mode,
                              Integer targetServerId, AffinityKey affinity) {
    public InvocationRoute {
        if (selector == null || mode == null) {
            throw new IllegalArgumentException("selector 和 mode 不能为空");
        }
        if (mode == RouteMode.DIRECT) {
            if (targetServerId == null || targetServerId < 0) {
                throw new IllegalArgumentException("DIRECT 必须提供非负 targetServerId");
            }
        } else if (targetServerId != null) {
            throw new IllegalArgumentException(mode + " 不能设置 targetServerId");
        }
    }

    public org.playmore.common.transport.proto.ServerType serverType() {
        return selector.serverType();
    }

    public String group() {
        return selector.group().value();
    }

    public String version() {
        return selector.version() == null ? null : selector.version().value();
    }

    public java.util.Map<String, String> tags() {
        return selector.tags().toStrings();
    }

    public String hashKey() {
        return affinity == null ? null : affinity.value();
    }

    public boolean isDirect() {
        return mode == RouteMode.DIRECT;
    }

    public boolean isBroadcast() {
        return mode == RouteMode.ALL;
    }

    public InvocationRoute withAffinity(AffinityKey key) {
        return new InvocationRoute(selector, mode, targetServerId, key);
    }

    public RpcRouteMeta toProto() {
        RpcRouteMeta.Builder builder = RpcRouteMeta.newBuilder()
                .setServerType(selector.serverType())
                .setScope(mode.scope())
                .setGroup(selector.group().value())
                .putAllTags(selector.tags().toStrings());
        if (selector.version() != null) {
            builder.setVersion(selector.version().value());
        }
        if (affinity != null) {
            builder.setHashKey(affinity.value());
        }
        if (mode == RouteMode.DIRECT) {
            builder.setTargetServerId(targetServerId);
        }
        return builder.build();
    }

    public static InvocationRoute fromProto(RpcRouteMeta meta) {
        if (meta == null) {
            throw new IllegalArgumentException("RpcRouteMeta 不能为空");
        }
        ServiceSelector selector = new ServiceSelector(meta.getServerType(),
                new ServiceGroup(meta.getGroup()),
                meta.getVersion().isBlank() ? null : new ServiceVersion(meta.getVersion()),
                RouteTags.fromStrings(meta.getTagsMap()));
        RouteMode mode = RouteMode.fromProto(meta.getScope());
        Integer target = mode == RouteMode.DIRECT ? meta.getTargetServerId() : null;
        AffinityKey affinity = meta.getHashKey().isBlank() ? null : new AffinityKey(meta.getHashKey());
        return new InvocationRoute(selector, mode, target, affinity);
    }
}
