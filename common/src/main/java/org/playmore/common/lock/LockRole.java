package org.playmore.common.lock;

/**
 * 本进程锁子系统角色（docs/refactor/52 §15）。
 */
public enum LockRole {
    /** 不签发、不验证；收到 x-lock-* 剥离 / fail closed */
    DISABLED,
    /** 只验签，不能成为 Owner */
    VERIFY_ONLY,
    /** 可成为 Owner（签发）也可验签 */
    FULL
}
