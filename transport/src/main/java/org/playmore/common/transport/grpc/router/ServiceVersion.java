package org.playmore.common.transport.grpc.router;

/** 受校验的可选服务版本。 */
public record ServiceVersion(String value) {
    public ServiceVersion {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("服务版本不能为空");
        }
        value = value.trim();
    }
}
