package org.playmore.common.lock;

import io.vertx.core.Context;
import io.vertx.core.Vertx;
import org.playmore.common.concurrent.lock.CoroutineLockHoldStack;
import org.playmore.common.concurrent.lock.CoroutineLockRejectedException;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 当前任务的 {@link CoroutineLineage} / hold 栈存取（docs/refactor/53 §9.1）。
 * <p>
 * 优先读 ThreadLocal（测试 / 适配层显式 activate），其次 Vert.x Context，
 * 都没有则惰性建根并绑定到当前 Context（无 Context 则只绑 ThreadLocal）。
 */
public final class CoroutineLineages {

    private static final Object LINEAGE_KEY = new Object();
    private static final Object AUTO_ROOT_KEY = new Object();
    private static final Object INBOUND_HINT_KEY = new Object();
    private static final ThreadLocal<CoroutineLineage> TL = new ThreadLocal<>();
    private static final ThreadLocal<Boolean> INBOUND_HINT = new ThreadLocal<>();
    private static final AtomicLong NEXT_SCOPE = new AtomicLong(1L);
    private static final ConcurrentHashMap<CoroutineLineage, CoroutineLockHoldStack> STACKS =
            new ConcurrentHashMap<>();

    private CoroutineLineages() {
    }

    public static CoroutineLineage current() {
        CoroutineLineage lin = currentOrNull();
        if (lin != null) {
            return lin;
        }
        return autoRoot();
    }

    public static CoroutineLineage currentOrNull() {
        CoroutineLineage tl = TL.get();
        if (tl != null) {
            return tl;
        }
        Context ctx = Vertx.currentContext();
        if (ctx != null) {
            Object v = ctx.get(LINEAGE_KEY);
            if (v instanceof CoroutineLineage lineage) {
                return lineage;
            }
        }
        return null;
    }

    /**
     * 无显式 scope 时按当前任务建根。绑定到 Context（若有）+ ThreadLocal。
     */
    public static CoroutineLineage autoRoot() {
        Context ctx = Vertx.currentContext();
        if (ctx != null) {
            Object existing = ctx.get(LINEAGE_KEY);
            if (existing instanceof CoroutineLineage lineage) {
                return lineage;
            }
        }
        long owner = Thread.currentThread().threadId();
        CoroutineLineage created = CoroutineLineage.root(new LockScopeId(owner, 0L, NEXT_SCOPE.getAndIncrement()));
        TL.set(created);
        if (ctx != null) {
            ctx.put(LINEAGE_KEY, created);
            ctx.put(AUTO_ROOT_KEY, Boolean.TRUE);
        }
        STACKS.computeIfAbsent(created, k -> new CoroutineLockHoldStack());
        return created;
    }

    public static CoroutineLineage newRoot() {
        long owner = Thread.currentThread().threadId();
        return CoroutineLineage.root(new LockScopeId(owner, 0L, NEXT_SCOPE.getAndIncrement()));
    }

    /**
     * 激活指定 lineage，close 时恢复先前值。
     */
    public static Scope activate(CoroutineLineage lineage) {
        return activate(lineage, false);
    }

    /**
     * 入站 hint（无 permit 签名）激活：可凭 hint 读重入，写重入必须拒绝（docs/53 §9.3 T-DIST-05）。
     */
    public static Scope activateInboundHint(CoroutineLineage lineage) {
        return activate(lineage, true);
    }

    public static boolean isInboundHint() {
        if (Boolean.TRUE.equals(INBOUND_HINT.get())) {
            return true;
        }
        Context ctx = Vertx.currentContext();
        return ctx != null && Boolean.TRUE.equals(ctx.get(INBOUND_HINT_KEY));
    }

    private static Scope activate(CoroutineLineage lineage, boolean inboundHint) {
        ObjectsRequire(lineage);
        LineageState prev = captureState();
        CoroutineLineage outgoing = currentOrNull();
        install(lineage, inboundHint);
        recycleIfSuperseded(outgoing, lineage);
        return () -> {
            restore0(prev);
            recycleIfSuperseded(lineage, prev.tlLineage);
        };
    }

    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    /**
     * 换装前态：lineage + 入站 hint 标记 + autoRoot 标记（TL / Vert.x Context 双层），
     * 供 {@link #restoreState(LineageState)} 成对精确还原（docs/53 §9.5）。
     */
    public static final class LineageState {
        private final CoroutineLineage tlLineage;
        private final Boolean tlHint;
        private final Context ctx;
        private final Object ctxLineage;
        private final Object ctxHint;
        private final Object ctxAutoRoot;

        private LineageState(CoroutineLineage tlLineage, Boolean tlHint, Context ctx,
                             Object ctxLineage, Object ctxHint, Object ctxAutoRoot) {
            this.tlLineage = tlLineage;
            this.tlHint = tlHint;
            this.ctx = ctx;
            this.ctxLineage = ctxLineage;
            this.ctxHint = ctxHint;
            this.ctxAutoRoot = ctxAutoRoot;
        }
    }

    /** 捕获当前 lineage + hint + autoRoot 标记前态（TL 与 Context 双层）。 */
    public static LineageState captureState() {
        Context ctx = Vertx.currentContext();
        return new LineageState(
                TL.get(), INBOUND_HINT.get(), ctx,
                ctx == null ? null : ctx.get(LINEAGE_KEY),
                ctx == null ? null : ctx.get(INBOUND_HINT_KEY),
                ctx == null ? null : ctx.get(AUTO_ROOT_KEY));
    }

    /**
     * 完整身份换装（docs/53 §9.5 回环重入）：安装 {@code next}（null = 清除）并
     * <b>清入站 hint 标记</b>——本地自建身份不受入站 hint 的写重入限制（hint 只约束
     * 「凭传播身份写重入他人锁」，不约束本地新 scope）。返回换装前态，供
     * {@link #restoreState(LineageState)} 成对还原。真正被替换掉的 lineage 空栈即时回收。
     */
    public static LineageState swap(CoroutineLineage next) {
        LineageState prev = captureState();
        CoroutineLineage outgoing = currentOrNull();
        install(next, false);
        recycleIfSuperseded(outgoing, next);
        return prev;
    }

    /**
     * 成对还原 {@link #captureState()} / {@link #swap(CoroutineLineage)} 捕获的前态
     * （lineage + hint + autoRoot 三层标记），真正被替换掉的 lineage 空栈即时回收。
     * 跨异步调用时须在捕获时的等价执行点（同一事件循环 / 虚拟线程上下文）调用。
     */
    public static void restoreState(LineageState state) {
        if (state == null) {
            throw CoroutineLockRejectedException.lineageMissing("restoreState 的前态不能为 null");
        }
        CoroutineLineage outgoing = currentOrNull();
        restore0(state);
        recycleIfSuperseded(outgoing, state.tlLineage);
    }

    /**
     * 仅当 {@code outgoing} 确实被 {@code incoming} 替换（值不等）时才回收其空栈——
     * 同值重装（如 {@code scope.call} 的阶段性重装）跳过，避免误删刚安装的栈条目。
     */
    private static void recycleIfSuperseded(CoroutineLineage outgoing, CoroutineLineage incoming) {
        if (outgoing == null || outgoing.equals(incoming)) {
            return;
        }
        recycleIfEmpty(outgoing);
    }

    /**
     * lineage 空栈回收：栈为空（或不存在）时移除 STACKS 条目，后续
     * {@link #holdStack()} 按需重建——避免 withScope / 入站激活路径的栈泄漏。
     */
    public static void recycleIfEmpty(CoroutineLineage lineage) {
        if (lineage == null) {
            return;
        }
        CoroutineLockHoldStack stack = STACKS.get(lineage);
        if (stack == null || stack.size() == 0) {
            STACKS.remove(lineage);
        }
    }

    /** 诊断/测试用：当前存活的 hold 栈数量。 */
    public static int stackCount() {
        return STACKS.size();
    }

    private static void install(CoroutineLineage next, boolean inboundHint) {
        Context ctx = Vertx.currentContext();
        if (next == null) {
            TL.remove();
            INBOUND_HINT.remove();
            if (ctx != null) {
                ctx.remove(LINEAGE_KEY);
                ctx.remove(INBOUND_HINT_KEY);
                ctx.remove(AUTO_ROOT_KEY);
            }
            return;
        }
        TL.set(next);
        if (ctx != null) {
            ctx.put(LINEAGE_KEY, next);
            // 显式身份换装后 autoRoot 标记不再成立（由 restore0 精确还原）
            ctx.remove(AUTO_ROOT_KEY);
        }
        if (inboundHint) {
            INBOUND_HINT.set(Boolean.TRUE);
            if (ctx != null) {
                ctx.put(INBOUND_HINT_KEY, Boolean.TRUE);
            }
        } else {
            INBOUND_HINT.remove();
            if (ctx != null) {
                ctx.remove(INBOUND_HINT_KEY);
            }
        }
        STACKS.computeIfAbsent(next, k -> new CoroutineLockHoldStack());
    }

    private static void restore0(LineageState st) {
        if (st.tlLineage == null) {
            TL.remove();
        } else {
            TL.set(st.tlLineage);
        }
        if (st.tlHint == null) {
            INBOUND_HINT.remove();
        } else {
            INBOUND_HINT.set(st.tlHint);
        }
        if (st.ctx == null) {
            return;
        }
        restoreCtxKey(st.ctx, LINEAGE_KEY, st.ctxLineage);
        restoreCtxKey(st.ctx, INBOUND_HINT_KEY, st.ctxHint);
        restoreCtxKey(st.ctx, AUTO_ROOT_KEY, st.ctxAutoRoot);
    }

    private static void restoreCtxKey(Context ctx, Object key, Object value) {
        if (value == null) {
            ctx.remove(key);
        } else {
            ctx.put(key, value);
        }
    }

    public static CoroutineLockHoldStack holdStack() {
        return STACKS.computeIfAbsent(current(), k -> new CoroutineLockHoldStack());
    }

    public static CoroutineLockHoldStack holdStackOf(CoroutineLineage lineage) {
        return STACKS.computeIfAbsent(lineage, k -> new CoroutineLockHoldStack());
    }

    public static CoroutineLockHoldStack holdStackOrNull() {
        CoroutineLineage lin = currentOrNull();
        return lin == null ? null : STACKS.get(lin);
    }

    /**
     * 任务边界：清惰性根 + 空栈。hold 未释放时由调用方先 forceRelease。
     */
    public static void clearTaskLocal() {
        CoroutineLineage lin = currentOrNull();
        if (lin != null) {
            CoroutineLockHoldStack stack = STACKS.get(lin);
            if (stack == null || stack.size() == 0) {
                STACKS.remove(lin);
            }
        }
        TL.remove();
        INBOUND_HINT.remove();
        Context ctx = Vertx.currentContext();
        if (ctx != null) {
            ctx.remove(LINEAGE_KEY);
            ctx.remove(AUTO_ROOT_KEY);
            ctx.remove(INBOUND_HINT_KEY);
        }
    }

    public static boolean isAutoRootBound() {
        Context ctx = Vertx.currentContext();
        return ctx != null && Boolean.TRUE.equals(ctx.get(AUTO_ROOT_KEY));
    }

    private static void ObjectsRequire(CoroutineLineage lineage) {
        if (lineage == null) {
            throw CoroutineLockRejectedException.lineageMissing("activate 的 lineage 不能为 null");
        }
    }
}
