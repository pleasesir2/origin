package org.playmore.common.lock;

import java.util.Objects;

/**
 * 锁键的不可逆短 digest（日志 / 状态表索引）。不含原始 identity。
 */
public final class LockKeyDigest {

    private final String hex;

    private LockKeyDigest(String hex) {
        this.hex = Objects.requireNonNull(hex, "hex");
    }

    public static LockKeyDigest of(String hex) {
        return new LockKeyDigest(hex);
    }

    public String hex() {
        return hex;
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof LockKeyDigest other && hex.equals(other.hex);
    }

    @Override
    public int hashCode() {
        return hex.hashCode();
    }

    @Override
    public String toString() {
        return hex;
    }
}
