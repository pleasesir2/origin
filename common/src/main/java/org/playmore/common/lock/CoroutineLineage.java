package org.playmore.common.lock;

import java.util.Arrays;
import java.util.Objects;

/**
 * 协程链路身份：根临界流程 + 分支路径（docs/refactor/53 §3.1）。
 * <p>
 * 重入判定：请求方 {@code R} 可重入持有者 {@code H}，当且仅当
 * {@code R.root.equals(H.root) && H.branchPath 是 R.branchPath 的前缀}（含相等）。
 * 兄弟分支不能重入。
 * <p>
 * {@code branchPath} 构造后永不修改、不对外暴露原数组，并缓存 hash。
 */
public final class CoroutineLineage {

    private static final byte[] EMPTY = new byte[0];

    private final LockScopeId root;
    private final byte[] branchPath;
    private final int hash;

    public CoroutineLineage(LockScopeId root, byte[] branchPath) {
        this.root = Objects.requireNonNull(root, "root");
        this.branchPath = branchPath == null || branchPath.length == 0
                ? EMPTY
                : Arrays.copyOf(branchPath, branchPath.length);
        this.hash = 31 * root.hashCode() + Arrays.hashCode(this.branchPath);
    }

    public static CoroutineLineage root(LockScopeId scopeId) {
        return new CoroutineLineage(scopeId, EMPTY);
    }

    public LockScopeId root() {
        return root;
    }

    public int branchDepth() {
        return branchPath.length;
    }

    /**
     * 防御性拷贝；热路径比较请用 {@link #isSelfOrDescendantOf}，不要取数组。
     */
    public byte[] branchPathCopy() {
        return branchPath.length == 0 ? EMPTY : Arrays.copyOf(branchPath, branchPath.length);
    }

    /**
     * 派生子分支。{@code childIndex} 追加到路径末尾。
     *
     * @throws org.playmore.common.concurrent.lock.CoroutineLockRejectedException 超过 maxBranchDepth
     */
    public CoroutineLineage derive(byte childIndex, int maxBranchDepth) {
        if (branchPath.length >= maxBranchDepth) {
            throw org.playmore.common.concurrent.lock.CoroutineLockRejectedException.branchDepth(maxBranchDepth);
        }
        byte[] next = Arrays.copyOf(branchPath, branchPath.length + 1);
        next[branchPath.length] = childIndex;
        return new CoroutineLineage(root, next);
    }

    /**
     * {@code this} 是否为 {@code holder} 自身或其后代（可重入）。
     */
    public boolean isSelfOrDescendantOf(CoroutineLineage holder) {
        if (holder == null) {
            return false;
        }
        if (this == holder) {
            return true;
        }
        if (!root.equals(holder.root)) {
            return false;
        }
        byte[] h = holder.branchPath;
        if (h.length > branchPath.length) {
            return false;
        }
        for (int i = 0; i < h.length; i++) {
            if (h[i] != branchPath[i]) {
                return false;
            }
        }
        return true;
    }

    public boolean sameRoot(CoroutineLineage other) {
        return other != null && root.equals(other.root);
    }

    public boolean isSiblingOf(CoroutineLineage other) {
        return other != null
                && root.equals(other.root)
                && !isSelfOrDescendantOf(other)
                && !other.isSelfOrDescendantOf(this);
    }

    public String toLogString() {
        if (branchPath.length == 0) {
            return root.toLogString() + "[]";
        }
        StringBuilder sb = new StringBuilder(root.toLogString()).append('[');
        for (int i = 0; i < branchPath.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(branchPath[i] & 0xff);
        }
        return sb.append(']').toString();
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof CoroutineLineage other)) {
            return false;
        }
        return hash == other.hash
                && root.equals(other.root)
                && Arrays.equals(branchPath, other.branchPath);
    }

    @Override
    public int hashCode() {
        return hash;
    }

    @Override
    public String toString() {
        return toLogString();
    }
}
