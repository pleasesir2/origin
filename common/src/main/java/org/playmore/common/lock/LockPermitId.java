package org.playmore.common.lock;

/**
 * 一次性远端写许可身份：{@code (ownerInstanceId, ownerEpoch, permitSeq)}。
 */
public final class LockPermitId {

    private final long ownerInstanceId;
    private final long ownerEpoch;
    private final long permitSeq;

    public LockPermitId(long ownerInstanceId, long ownerEpoch, long permitSeq) {
        this.ownerInstanceId = ownerInstanceId;
        this.ownerEpoch = ownerEpoch;
        this.permitSeq = permitSeq;
    }

    public long ownerInstanceId() {
        return ownerInstanceId;
    }

    public long ownerEpoch() {
        return ownerEpoch;
    }

    public long permitSeq() {
        return permitSeq;
    }

    public String toLogString() {
        String hex = Long.toHexString(ownerInstanceId);
        String prefix = hex.length() <= 6 ? hex : hex.substring(hex.length() - 6);
        return prefix + "-" + ownerEpoch + "-p" + permitSeq;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof LockPermitId other)) {
            return false;
        }
        return ownerInstanceId == other.ownerInstanceId
                && ownerEpoch == other.ownerEpoch
                && permitSeq == other.permitSeq;
    }

    @Override
    public int hashCode() {
        int h = Long.hashCode(ownerInstanceId);
        h = 31 * h + Long.hashCode(ownerEpoch);
        return 31 * h + Long.hashCode(permitSeq);
    }

    @Override
    public String toString() {
        return toLogString();
    }
}
