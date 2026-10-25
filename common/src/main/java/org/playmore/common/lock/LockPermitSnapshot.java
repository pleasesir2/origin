package org.playmore.common.lock;

import java.util.Objects;

/**
 * 已签发写许可的只读快照（签名本身由 transport codec 持有，不进本对象）。
 */
public final class LockPermitSnapshot {

    private final LockPermitId permitId;
    private final LockScopeId scopeId;
    private final long permitSeq;
    private final long issuedAtMillis;
    private final long validUntilMillis;
    private final String audience;
    private final String targetServerId;
    private final LockPermitMode mode;

    public LockPermitSnapshot(LockPermitId permitId, LockScopeId scopeId, long permitSeq,
                              long issuedAtMillis, long validUntilMillis,
                              String audience, String targetServerId) {
        this(permitId, scopeId, permitSeq, issuedAtMillis, validUntilMillis, audience, targetServerId,
                LockPermitMode.EXCLUSIVE);
    }

    public LockPermitSnapshot(LockPermitId permitId, LockScopeId scopeId, long permitSeq,
                              long issuedAtMillis, long validUntilMillis,
                              String audience, String targetServerId, LockPermitMode mode) {
        this.permitId = Objects.requireNonNull(permitId, "permitId");
        this.scopeId = Objects.requireNonNull(scopeId, "scopeId");
        this.permitSeq = permitSeq;
        this.issuedAtMillis = issuedAtMillis;
        this.validUntilMillis = validUntilMillis;
        this.audience = audience;
        this.targetServerId = targetServerId;
        this.mode = LockPermitMode.orExclusive(mode);
    }

    public LockPermitId permitId() {
        return permitId;
    }

    public LockScopeId scopeId() {
        return scopeId;
    }

    public long permitSeq() {
        return permitSeq;
    }

    public long issuedAtMillis() {
        return issuedAtMillis;
    }

    public long validUntilMillis() {
        return validUntilMillis;
    }

    public String audience() {
        return audience;
    }

    public String targetServerId() {
        return targetServerId;
    }

    public LockPermitMode mode() {
        return mode;
    }

    public FencingToken toFencingToken(long ownerEpoch) {
        return new FencingToken(scopeId, permitSeq, ownerEpoch, validUntilMillis);
    }
}
