package org.playmore.common.lock;

import java.util.Arrays;
import java.util.Objects;

/**
 * 跨边界传播用的 scope 快照（无签名；写权限另见 {@link LockPermitSnapshot}）。
 */
public final class LockScopeSnapshot {

    public enum Mode {
        HINT_ONLY,
        WRITE_AUTHORITY,
        READ_AUTHORITY
    }

    private final LockScopeId scopeId;
    private final byte[] branchPath;
    private final String namespaceId;
    private final LockKeyDigest keyDigest;
    private final Mode mode;

    public LockScopeSnapshot(LockScopeId scopeId, byte[] branchPath, String namespaceId,
                             LockKeyDigest keyDigest, Mode mode) {
        this.scopeId = Objects.requireNonNull(scopeId, "scopeId");
        this.branchPath = branchPath == null ? new byte[0] : Arrays.copyOf(branchPath, branchPath.length);
        this.namespaceId = Objects.requireNonNull(namespaceId, "namespaceId");
        this.keyDigest = keyDigest;
        this.mode = mode == null ? Mode.HINT_ONLY : mode;
    }

    public LockScopeId scopeId() {
        return scopeId;
    }

    public byte[] branchPath() {
        return Arrays.copyOf(branchPath, branchPath.length);
    }

    public int branchDepth() {
        return branchPath.length;
    }

    public String namespaceId() {
        return namespaceId;
    }

    public LockKeyDigest keyDigest() {
        return keyDigest;
    }

    public Mode mode() {
        return mode;
    }

    public boolean isAncestorOf(byte[] incoming) {
        if (incoming == null) {
            return branchPath.length == 0;
        }
        if (incoming.length < branchPath.length) {
            return false;
        }
        for (int i = 0; i < branchPath.length; i++) {
            if (incoming[i] != branchPath[i]) {
                return false;
            }
        }
        return true;
    }

    public boolean isDescendantOf(byte[] holderActive) {
        byte[] incoming = branchPath;
        if (holderActive == null || holderActive.length == 0) {
            return true;
        }
        if (incoming.length < holderActive.length) {
            return false;
        }
        for (int i = 0; i < holderActive.length; i++) {
            if (incoming[i] != holderActive[i]) {
                return false;
            }
        }
        return incoming.length > holderActive.length || incoming.length == holderActive.length;
    }
}
