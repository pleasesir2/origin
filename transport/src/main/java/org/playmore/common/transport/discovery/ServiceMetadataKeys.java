package org.playmore.common.transport.discovery;

/**
 * Provider 注册 metadata 的稳定键。
 */
public final class ServiceMetadataKeys {

    public static final String VERSION = "version";
    public static final String WEIGHT = "weight";
    public static final String CAPABILITY_PREFIX = "capability.";
    public static final String TAG_PREFIX = "tag.";

    private ServiceMetadataKeys() {
    }

    public static String capability(String serviceName) {
        if (serviceName == null || serviceName.isBlank()) {
            throw new IllegalArgumentException("serviceName 不能为空");
        }
        return CAPABILITY_PREFIX + serviceName;
    }

    public static String tag(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("tag key 不能为空");
        }
        return TAG_PREFIX + key;
    }
}
