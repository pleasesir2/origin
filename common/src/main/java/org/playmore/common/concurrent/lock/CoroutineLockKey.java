package org.playmore.common.concurrent.lock;

import java.util.Objects;

/**
 * 锁键：低基数 {@link LockNamespace} + 动态资源身份（docs/refactor/53 §5）。
 * <p>
 * 热路径请用 {@code lockWrite(ns, identity)}，避免构造本对象。
 */
public abstract class CoroutineLockKey {

    private final LockNamespace namespace;

    CoroutineLockKey(LockNamespace namespace) {
        this.namespace = Objects.requireNonNull(namespace, "namespace");
    }

    public static CoroutineLockKey of(LockNamespace namespace, long identity) {
        return new LongKey(namespace, identity);
    }

    public static CoroutineLockKey of(LockNamespace namespace, String identity) {
        return new StringKey(namespace, Objects.requireNonNull(identity, "identity"));
    }

    public final LockNamespace namespace() {
        return namespace;
    }

    public final String digest() {
        return digestOf(hashCode());
    }

    /**
     * key 摘要的**单一真相源**（docs/53 §9.1 keyDigest / §14.3 permit 匹配）：
     * 由 key 的 {@code hashCode()}（= {@code ns.index()*31 + identity.hashCode()}）
     * 经 fmix32 混淆得出。`StripedCoroutineLock` 的 permit 匹配走同一入口——
     * 公式**只允许存在这一份**，复制会造成 permit 静默不匹配（退化为拒绝取锁）。
     */
    public static String digestOf(int keyHashCode) {
        int h = keyHashCode;
        h ^= h >>> 16;
        h *= 0x7feb352d;
        h ^= h >>> 15;
        h *= 0x846ca68b;
        h ^= h >>> 16;
        return Integer.toHexString(h);
    }

    /** 与 {@code LongKey.hashCode()} 同源的 hash（无需构造 key 对象）。 */
    public static int hashOf(LockNamespace namespace, long identity) {
        return namespace.index() * 31 + Long.hashCode(identity);
    }

    /** 与 {@code StringKey.hashCode()} 同源的 hash（无需构造 key 对象）。 */
    public static int hashOf(LockNamespace namespace, String identity) {
        return namespace.index() * 31 + identity.hashCode();
    }

    @Override
    public abstract boolean equals(Object obj);

    @Override
    public abstract int hashCode();

    public static final class LongKey extends CoroutineLockKey {
        private final long identity;

        LongKey(LockNamespace namespace, long identity) {
            super(namespace);
            this.identity = identity;
        }

        public long identity() {
            return identity;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof LongKey other)) {
                return false;
            }
            return identity == other.identity && namespace().index() == other.namespace().index();
        }

        @Override
        public int hashCode() {
            return namespace().index() * 31 + Long.hashCode(identity);
        }
    }

    public static final class StringKey extends CoroutineLockKey {
        private final String identity;

        StringKey(LockNamespace namespace, String identity) {
            super(namespace);
            this.identity = identity;
        }

        public String identity() {
            return identity;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof StringKey other)) {
                return false;
            }
            return identity.equals(other.identity) && namespace().index() == other.namespace().index();
        }

        @Override
        public int hashCode() {
            return namespace().index() * 31 + identity.hashCode();
        }
    }
}
