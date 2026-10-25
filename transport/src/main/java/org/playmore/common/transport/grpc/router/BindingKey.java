package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.proto.ServerType;

/** 避免热路径字符串拼接的接口绑定键。 */
public record BindingKey(String interfaceName, ServerType serverType) {
    public BindingKey {
        if (interfaceName == null || interfaceName.isBlank() || serverType == null) {
            throw new IllegalArgumentException("interfaceName 和 serverType 不能为空");
        }
    }
}
