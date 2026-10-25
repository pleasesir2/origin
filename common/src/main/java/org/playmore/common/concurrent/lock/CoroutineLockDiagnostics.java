package org.playmore.common.concurrent.lock;

import java.util.List;

/**
 * 运维诊断快照：只含 digest，不含原始 identity（docs/refactor/53 §20.2）。
 */
public record CoroutineLockDiagnostics(
        int activeKeys,
        int pending,
        int armedTimers,
        List<WaiterStat> topWaiters,
        List<HoldStat> topHolds,
        List<EntryStat> topQueues,
        String waitForGraph) {

    public record WaiterStat(String namespace, String keyDigest, String mode, long waitMillis, String lineage) {
    }

    public record HoldStat(String namespace, String keyDigest, String mode, long holdMillis, String lineage) {
    }

    public record EntryStat(String namespace, String keyDigest, int queueDepth, int readers, boolean writeLocked) {
    }

    public String render() {
        StringBuilder sb = new StringBuilder(256);
        sb.append("keys=").append(activeKeys)
                .append(" pending=").append(pending)
                .append(" timers=").append(armedTimers)
                .append('\n');
        for (WaiterStat w : topWaiters) {
            sb.append("  wait ").append(w.namespace()).append('/').append(w.keyDigest())
                    .append(' ').append(w.mode()).append(' ').append(w.waitMillis()).append("ms ")
                    .append(w.lineage()).append('\n');
        }
        for (HoldStat h : topHolds) {
            sb.append("  hold ").append(h.namespace()).append('/').append(h.keyDigest())
                    .append(' ').append(h.mode()).append(' ').append(h.holdMillis()).append("ms ")
                    .append(h.lineage()).append('\n');
        }
        for (EntryStat e : topQueues) {
            sb.append("  queue ").append(e.namespace()).append('/').append(e.keyDigest())
                    .append(" depth=").append(e.queueDepth())
                    .append(" readers=").append(e.readers())
                    .append(" write=").append(e.writeLocked()).append('\n');
        }
        if (waitForGraph != null && !waitForGraph.isBlank()) {
            sb.append(waitForGraph);
        }
        return sb.toString();
    }
}
