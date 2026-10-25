package org.playmore.common.transport.discovery;

import org.playmore.common.transport.proto.ServerType;

import java.util.Objects;

/**
 * 服务节点唯一标识。
 *
 * @param serverType Provider 服务类型
 * @param group      服务分组
 * @param serverId   节点 ID（允许为 0）
 */
public record NodeKey(ServerType serverType, String group, int serverId) {

    public NodeKey {
        Objects.requireNonNull(serverType, "serverType");
        if (serverType == ServerType.SERVER_TYPE_UNSPECIFIED || serverType == ServerType.UNRECOGNIZED) {
            throw new IllegalArgumentException("非法服务类型: " + serverType);
        }
        group = normalizeGroup(group);
        if (serverId < 0) {
            throw new IllegalArgumentException("serverId 不能小于 0: " + serverId);
        }
    }

    public static NodeKey from(ServiceInstance instance) {
        Objects.requireNonNull(instance, "instance");
        return new NodeKey(instance.getServerType(), instance.getGroup(), instance.getServerId());
    }

    public static String normalizeGroup(String group) {
        return group == null || group.isBlank() ? ServiceInstance.DEFAULT_GROUP : group;
    }

    @Override
    public String toString() {
        return ServerTypes.toEtcdName(serverType) + "[" + group + "]-" + serverId;
    }
}
