package org.playmore.common.lock;

import org.jetbrains.annotations.NotNull;

/**
 * 一次根业务临界流程的身份：{@code (ownerInstanceId, ownerEpoch, scopeSeq)}。
 * <p>
 * 由 Owner 单线程单调序号派生，不可伪造性由 HMAC permit 保证（docs/refactor/52 §9.2）。
 */
public record LockScopeId(long ownerInstanceId, long ownerEpoch, long scopeSeq) {

    /**
     * 日志短形式：{@code hex6-epoch-seq}。
     */
    public String toLogString() {
        String hex = Long.toHexString(ownerInstanceId);
        String prefix = hex.length() <= 6 ? hex : hex.substring(hex.length() - 6);
        return prefix + "-" + ownerEpoch + "-" + scopeSeq;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof LockScopeId(long instanceId, long epoch, long seq))) {
            return false;
        }
        return ownerInstanceId == instanceId
                && ownerEpoch == epoch
                && scopeSeq == seq;
    }

    @Override
    public int hashCode() {
        int h = Long.hashCode(ownerInstanceId);
        h = 31 * h + Long.hashCode(ownerEpoch);
        return 31 * h + Long.hashCode(scopeSeq);
    }

    @NotNull
    @Override
    public String toString() {
        return toLogString();
    }
}
