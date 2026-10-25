package org.playmore.common.concurrent.lock;

/**
 * §14.3.1 裁决第 1 行：B 侧持匹配活跃 permit（同 namespace+key+mode 足够）时的
 * 本地重入层。permit 本身就是 owner 侧「该 lineage 已持锁」的已签名证明，
 * 权威生命周期由签发方（{@code callWithWriteAuthority} 的 scope）管理，
 * 本层仅向嵌套代码暴露重入身份；close 幂等空操作（重复 close 不产生副作用）。
 */
record PermitReentryHold(CoroutineLockMode mode) implements CoroutineLockHold {

    @Override
    public void close() {
        // 权威持有由 permit 签发方释放；本层无 owner 侧状态需要归还
    }

    @Override
    public boolean isHeld() {
        return true;
    }

    @Override
    public boolean reentrant() {
        return true;
    }

    @Override
    public long fencingToken() {
        // fence 由 permit 权威持有（callWithWriteAuthority 的 fence），本层不重复暴露
        return 0L;
    }

    @Override
    public CoroutineLockHold downgrade() {
        throw new UnsupportedOperationException(
                "permit 重入层不支持降级：请在 owner 侧 scope 内执行 downgrade");
    }
}
