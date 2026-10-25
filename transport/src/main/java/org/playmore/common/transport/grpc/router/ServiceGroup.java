package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.discovery.ServiceInstance;

/** 受校验的服务分组。 */
public record ServiceGroup(String value) {
    public static final ServiceGroup DEFAULT = new ServiceGroup(ServiceInstance.DEFAULT_GROUP);

    public ServiceGroup {
        value = value == null || value.isBlank() ? ServiceInstance.DEFAULT_GROUP : value.trim();
        if (value.contains("/")) {
            throw new IllegalArgumentException("服务分组不能包含 '/': " + value);
        }
    }
}
