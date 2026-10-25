package org.playmore.api.cache.multilevel;

/**
 * 驻留层策略：<b>永不淘汰</b>（在线玩家 / 持锁 Owner 的钉住停靠层）。
 * <p>
 * 无顺序结构、无状态，全局共享一个实例；维护线程对本层不做容量收缩与空闲过期，
 * 超过 {@code maxWeight} 只限频告警。
 *
 * @param <K> 键
 * @param <V> 值
 * @author playmore
 */
final class PinnedPolicy<K, V> implements TierPolicy<K, V> {

    private static final PinnedPolicy<?, ?> INSTANCE = new PinnedPolicy<>();

    private PinnedPolicy() {
    }

    @SuppressWarnings("unchecked")
    static <K, V> PinnedPolicy<K, V> instance() {
        return (PinnedPolicy<K, V>) INSTANCE;
    }

    @Override
    public boolean evictable() {
        return false;
    }

    @Override
    public void onEnter(CacheNode<K, V> node) {
        // 无顺序结构
    }

    @Override
    public void onAccess(CacheNode<K, V> node) {
        // 无顺序结构
    }

    @Override
    public void onLeave(CacheNode<K, V> node) {
        // 无顺序结构
    }

    @Override
    public CacheNode<K, V> selectVictim() {
        return null;
    }
}
