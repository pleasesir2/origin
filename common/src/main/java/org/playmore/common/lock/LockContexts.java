package org.playmore.common.lock;

/**
 * 当前执行栈上的 lock context（ThreadLocal）。
 * <p>
 * P3 起与 {@code ContextSnapshot} 共用本入口：capture / activate / restore 一起走，
 * 不再另起一套生命周期。
 */
public final class LockContexts {

    private static final ThreadLocal<LockPropagation> CURRENT = new ThreadLocal<>();

    private LockContexts() {
    }

    public static LockPropagation current() {
        return CURRENT.get();
    }

    public static void activate(LockPropagation snapshot) {
        if (snapshot == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(snapshot);
        }
    }

    public static void clear() {
        CURRENT.remove();
    }

    public static boolean hasWriteAuthority() {
        LockPropagation current = CURRENT.get();
        return current != null && current.hasWriteAuthority();
    }

    public static boolean hasActivePermit() {
        LockPropagation current = CURRENT.get();
        return current != null && current.hasActivePermit();
    }

    /**
     * 激活 {@code next}，返回的 close 恢复先前快照。
     */
    public static AutoCloseable open(LockPropagation next) {
        LockPropagation prev = CURRENT.get();
        activate(next);
        return () -> activate(prev);
    }

    /**
     * 出站兜底（docs/53 §9.1「存在必转发」/ §9.5 回环重入）：无显式 scope 但当前任务
     * 持有 lineage（如裸 {@code lockWrite} 持锁中发起 RPC / EventBus request）时，
     * 合成 HINT_ONLY 传播快照随请求带走，对端凭 hint 可读重入；写重入仍须 permit 验签（§9.3）。
     * 无 lineage 时返回 null（零分配）。
     */
    public static LockPropagation hintFromCurrentLineage() {
        CoroutineLineage lineage = CoroutineLineages.currentOrNull();
        if (lineage == null) {
            return null;
        }
        LockScopeId root = lineage.root();
        return new LockPropagation(new LockScopeSnapshot(
                root, lineage.branchPathCopy(), "", null, LockScopeSnapshot.Mode.HINT_ONLY),
                root.ownerEpoch(), 0);
    }
}
