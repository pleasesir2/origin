package org.playmore.api.lock;

import org.playmore.common.concurrent.lock.CoroutineLock;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.CoroutineLockDiagnostics;

/**
 * {@code gm lock diag [topN]} / {@code /debug/lock} 的文本快照（docs/refactor/53 §20.2）。
 */
public final class LockDiag {

    private LockDiag() {
    }

    public static String render(int topN) {
        CoroutineLock<?> locks = CoroutineLocks.processOrNull();
        if (locks == null) {
            return "LockSubsystem 未绑定";
        }
        return render(locks.diagnostics(Math.max(1, topN)));
    }

    public static String render(CoroutineLockDiagnostics diagnostics) {
        return diagnostics == null ? "" : diagnostics.render();
    }
}
