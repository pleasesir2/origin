package org.playmore.common.concurrent.lock;

import org.playmore.common.lock.CoroutineLineage;

import java.util.List;

/**
 * 死锁环路文本渲染（docs/refactor/53 §11.2）。
 */
final class LockDeadlockReporter {

    private LockDeadlockReporter() {
    }

    static String render(List<Hop> hops, boolean sibling) {
        StringBuilder sb = new StringBuilder(sibling ? "SIBLING_DEADLOCK\n" : "DEADLOCK\n");
        sb.append("  环路：\n");
        for (Hop hop : hops) {
            sb.append("    ").append(hop.lineage.toLogString())
                    .append(" 持有 ").append(hop.heldNs).append('/').append(hop.heldDigest)
                    .append('(').append(hop.heldMode).append(")，等待 ")
                    .append(hop.waitNs).append('/').append(hop.waitDigest)
                    .append('(').append(hop.waitMode).append(")\n");
        }
        sb.append("  修复建议：统一加锁顺序（建议按 namespace.index() 升序），或使用 multiLock（§22.2）");
        if (sibling) {
            sb.append("\n  同一 scope 的两个并发分支争锁：在派生分支前取锁，或改为顺序执行");
        }
        return sb.toString();
    }

    record Hop(CoroutineLineage lineage, String heldNs, String heldDigest, String heldMode,
               String waitNs, String waitDigest, String waitMode) {
    }
}
