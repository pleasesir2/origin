package org.playmore.common.concurrent.lock;

/**
 * 锁准入裁决（doc/54 §3.1）。仅 {@link #denied(String)} 会阻断获取。
 */
public record LockAdmissionDecision(boolean allowed, String reason) {

    public static LockAdmissionDecision allow() {
        return new LockAdmissionDecision(true, null);
    }

    public static LockAdmissionDecision denied(String reason) {
        return new LockAdmissionDecision(false, reason);
    }
}
