package org.playmore.common.transport.grpc.router;

/** 一致性哈希亲和键及预计算 64 位哈希。 */
public record AffinityKey(String value, long hash) {
    public AffinityKey(String value) {
        this(requireValue(value), fnv1a64(requireValue(value)));
    }

    private static String requireValue(String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("亲和键不能为空");
        }
        return value;
    }

    private static long fnv1a64(String value) {
        long result = 0xcbf29ce484222325L;
        for (int i = 0; i < value.length(); i++) {
            result ^= value.charAt(i);
            result *= 0x100000001b3L;
        }
        return result;
    }
}
