package org.playmore.common.concurrent.lock;

/**
 * 锁 fence 签发 SPI（doc/54 §3.3/D54-3）。
 * <p>
 * 本期生产装配全部 {@link #NO_FENCE}（{@code CoroutineLockHold#fencingToken()} 固定 0）。
 * 未来启用必须同时具备「稳定单调签发 + 副作用端强制校验」（D54-4），
 * 禁止依赖可回收 {@code LockEntry} 的 version/address/hash。
 */
@FunctionalInterface
public interface LockFenceIssuer {

    /**
     * 返回 &gt; 0 的稳定、同 key 单调递增 token；0 表示不启用。
     */
    long issue(LockNamespace namespace, long longIdentity, String stringIdentity);

    LockFenceIssuer NO_FENCE = (ns, longId, strId) -> 0L;
}
