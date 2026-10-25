package org.playmore.common.concurrent.lock;

/**
 * PROPAGATE_NO_COUNT 内部快捷路径（业务不可见）。
 */
final class NoopHold implements CoroutineLockHold {

    static final NoopHold INSTANCE = new NoopHold();

    private NoopHold() {
    }

    @Override
    public void close() {
    }

    @Override
    public boolean isHeld() {
        return false;
    }

    @Override
    public CoroutineLockMode mode() {
        return CoroutineLockMode.SHARED;
    }

    @Override
    public boolean reentrant() {
        return true;
    }

    @Override
    public long fencingToken() {
        return 0L;
    }

    @Override
    public CoroutineLockHold downgrade() {
        throw CoroutineLockRejectedException.illegalState("NoopHold 不可 downgrade");
    }
}
