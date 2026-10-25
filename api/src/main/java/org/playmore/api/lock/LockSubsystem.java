package org.playmore.api.lock;

import org.playmore.common.component.AutoBind;
import org.playmore.common.concurrent.lock.CoroutineLock;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.CoroutineLockKey;

/**
 * 进程级锁子系统门面（docs/refactor/53 §28.2，doc/54 §10.2 简化）。
 * 由 {@link LockSubsystemComponent} 启动绑定。
 * <p>
 * 只暴露接口与诊断：{@code striped()} 业务暴露与 owner discipline 安装已随
 * doc/54 D54-2 删除（fence/owner 扩展经 {@code LockNamespaceProfile} SPI 另行安装）。
 */
@AutoBind
public final class LockSubsystem {

    public CoroutineLock<CoroutineLockKey> locks() {
        return CoroutineLocks.requireProcess();
    }

    /** {@code gm lock diag [topN]} */
    public String diag(int topN) {
        return LockDiag.render(topN);
    }
}
