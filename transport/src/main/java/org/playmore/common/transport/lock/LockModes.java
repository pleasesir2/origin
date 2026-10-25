package org.playmore.common.transport.lock;

import org.playmore.common.lock.LockPermitMode;
import org.playmore.common.lock.LockScopeSnapshot;
import org.playmore.common.transport.proto.PbLockMode;

/**
 * {@link PbLockMode} ↔ 本地 mode。UNSPECIFIED 按 EXCLUSIVE / 调用方 fallback 解释。
 */
final class LockModes {

    private LockModes() {
    }

    static PbLockMode toProto(LockScopeSnapshot.Mode mode) {
        if (mode == LockScopeSnapshot.Mode.WRITE_AUTHORITY) {
            return PbLockMode.LOCK_MODE_EXCLUSIVE;
        }
        if (mode == LockScopeSnapshot.Mode.READ_AUTHORITY) {
            return PbLockMode.LOCK_MODE_SHARED;
        }
        return PbLockMode.LOCK_MODE_UNSPECIFIED;
    }

    static PbLockMode toProto(LockPermitMode mode) {
        if (mode == LockPermitMode.SHARED) {
            return PbLockMode.LOCK_MODE_SHARED;
        }
        return PbLockMode.LOCK_MODE_EXCLUSIVE;
    }

    static LockScopeSnapshot.Mode fromProto(PbLockMode mode, LockScopeSnapshot.Mode unspecified) {
        if (mode == PbLockMode.LOCK_MODE_SHARED) {
            return LockScopeSnapshot.Mode.READ_AUTHORITY;
        }
        if (mode == PbLockMode.LOCK_MODE_EXCLUSIVE) {
            return LockScopeSnapshot.Mode.WRITE_AUTHORITY;
        }
        return unspecified == null ? LockScopeSnapshot.Mode.HINT_ONLY : unspecified;
    }

    static LockPermitMode permitFromProto(PbLockMode mode) {
        if (mode == PbLockMode.LOCK_MODE_SHARED) {
            return LockPermitMode.SHARED;
        }
        return LockPermitMode.EXCLUSIVE;
    }
}
