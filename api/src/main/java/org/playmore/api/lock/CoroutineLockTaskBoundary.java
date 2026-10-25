package org.playmore.api.lock;

import org.playmore.common.concurrent.lock.CoroutineLockHoldStack;
import org.playmore.common.lock.CoroutineLineage;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.LockMetric;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.function.Supplier;

/**
 * 任务边界包装：泄漏强制释放 + 惰性 lineage 清理（docs/refactor/53 §12 D-2，
 * doc/54 §5.4 改造——不再接收 lock 参数，水位之上的 Hold 经统一释放状态机
 * {@code HoldStack.forceCloseFrom} 强制关闭）。
 */
public final class CoroutineLockTaskBoundary {

    private static final Logger log = LogManager.getLogger(CoroutineLockTaskBoundary.class);

    private CoroutineLockTaskBoundary() {
    }

    public static void run(Runnable task) {
        call(() -> {
            task.run();
            return null;
        });
    }

    public static <T> T call(Supplier<T> task) {
        return call(task, (PinSession) null);
    }

    /**
     * @param pin 非空时包住整段任务（持锁期间禁止 Actor LRU 淘汰，docs/53 §28.4）
     */
    public static <T> T call(Supplier<T> task, PinSession pin) {
        CoroutineLockHoldStack stack = CoroutineLineages.holdStackOrNull();
        int mark = stack == null ? 0 : stack.mark();
        boolean pinned = pin != null && pin.pin();
        try {
            return task.get();
        } finally {
            if (pinned) {
                pin.unpin();
            }
            forceCloseFromMark(mark);
            CoroutineLineages.clearTaskLocal();
        }
    }

    /**
     * 泄漏兜底：只关闭本任务水位之上仍 {@code OPEN} 的 Hold（doc/54 §5.4）。
     * 升级句柄被强制关闭时其恢复的挂起读层由 {@code forceCloseFrom} 逆序继续处理，
     * 外层任务资产不被误伤。
     */
    private static void forceCloseFromMark(int mark) {
        CoroutineLockHoldStack after = CoroutineLineages.holdStackOrNull();
        if (after == null || after.size() <= mark) {
            return;
        }
        CoroutineLineage lineage = CoroutineLineages.currentOrNull();
        int forced = after.forceCloseFrom(mark);
        if (forced > 0) {
            MetricsManager.increment(LockMetric.LEAK_FORCED);
            log.error("CoroutineLockHold 泄漏，任务边界强制释放 {} 层 lineage={}",
                    forced, lineage == null ? "?" : lineage.toLogString());
        }
    }

    /**
     * 任务期间的保活钩子。当前没有生产实现；在线 Actor 保活走缓存 pin，
     * 只允许 {@code PlayerManagerComponent} 调用。
     */
    public interface PinSession {
        boolean pin();

        void unpin();
    }
}
