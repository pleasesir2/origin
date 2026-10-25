package org.playmore.common.lock;

/**
 * 跨线程 / 跨进程传播的 lock context（docs/refactor/52 §9.1）。
 * <p>
 * 由 Owner runtime 或 Provider runtime 创建；业务代码不得自行构造后当作授权。
 */
public record LockPropagation(
        LockScopeSnapshot scope,
        long ownerEpoch,
        int inFlightRemoteOnBranch,
        LockPermitSnapshot permit) {

    public LockPropagation {
        if (scope == null) {
            throw new IllegalArgumentException("scope");
        }
    }

    public LockPropagation(LockScopeSnapshot scope, long ownerEpoch, int inFlightRemoteOnBranch) {
        this(scope, ownerEpoch, inFlightRemoteOnBranch, null);
    }

    public boolean hasWriteAuthority() {
        return scope.mode() == LockScopeSnapshot.Mode.WRITE_AUTHORITY;
    }

    public boolean hasReadAuthority() {
        return scope.mode() == LockScopeSnapshot.Mode.READ_AUTHORITY;
    }

    public boolean hasActivePermit() {
        return permit != null && (hasWriteAuthority() || hasReadAuthority());
    }

    public LockScopeId scopeId() {
        return scope.scopeId();
    }
}
