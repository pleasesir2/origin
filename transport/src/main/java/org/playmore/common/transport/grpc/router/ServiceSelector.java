package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.proto.ServerType;

/** 候选服务选择条件。 */
public record ServiceSelector(ServerType serverType, ServiceGroup group,
                              ServiceVersion version, RouteTags tags) {
    public ServiceSelector {
        if (serverType == null || serverType == ServerType.SERVER_TYPE_UNSPECIFIED
                || serverType == ServerType.UNRECOGNIZED) {
            throw new IllegalArgumentException("非法 serverType: " + serverType);
        }
        group = group == null ? ServiceGroup.DEFAULT : group;
        tags = tags == null ? RouteTags.EMPTY : tags;
    }

    public static ServiceSelector of(ServerType serverType) {
        return new ServiceSelector(serverType, ServiceGroup.DEFAULT, null, RouteTags.EMPTY);
    }
}
