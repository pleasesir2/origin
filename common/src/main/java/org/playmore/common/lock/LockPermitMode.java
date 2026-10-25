package org.playmore.common.lock;

/**
 * permit 授予模式（docs/refactor/53 §14.2）。缺省按 {@link #EXCLUSIVE} 解释。
 */
public enum LockPermitMode {
    SHARED,
    EXCLUSIVE;

    public static LockPermitMode orExclusive(LockPermitMode mode) {
        return mode == null ? EXCLUSIVE : mode;
    }

    public boolean isWrite() {
        return this == EXCLUSIVE;
    }
}
