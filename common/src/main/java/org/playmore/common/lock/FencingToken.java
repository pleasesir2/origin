package org.playmore.common.lock;

import java.util.Objects;

/**
 * 关键 DAO 写入必须显式接收的 fence（docs/refactor/52 §10 / §12.3）。
 * HINT_ONLY 上下文拿不到本对象。
 */
public final class FencingToken {

    private final LockScopeId scopeId;
    private final long permitSeq;
    private final long ownerEpoch;
    private final long validUntilMillis;

    public FencingToken(LockScopeId scopeId, long permitSeq, long ownerEpoch, long validUntilMillis) {
        this.scopeId = Objects.requireNonNull(scopeId, "scopeId");
        this.permitSeq = permitSeq;
        this.ownerEpoch = ownerEpoch;
        this.validUntilMillis = validUntilMillis;
    }

    public LockScopeId scopeId() {
        return scopeId;
    }

    public long permitSeq() {
        return permitSeq;
    }

    public long ownerEpoch() {
        return ownerEpoch;
    }

    public long validUntilMillis() {
        return validUntilMillis;
    }

    public boolean expired(long nowMillis) {
        return nowMillis >= validUntilMillis;
    }
}
