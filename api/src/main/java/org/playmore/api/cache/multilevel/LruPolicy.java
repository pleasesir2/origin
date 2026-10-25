package org.playmore.api.cache.multilevel;

/**
 * 经典 LRU 策略（兜底层）：命中 / 写入挪到尾端，牺牲者恒取首端（最久未访问）。
 *
 * @param <K> 键
 * @param <V> 值
 * @author playmore
 */
final class LruPolicy<K, V> implements TierPolicy<K, V> {

    private final IntrusiveDeque<K, V> deque = new IntrusiveDeque<>();

    @Override
    public boolean accessOrdered() {
        return true;
    }

    @Override
    public void onEnter(CacheNode<K, V> node) {
        deque.addLast(node);
    }

    @Override
    public void onAccess(CacheNode<K, V> node) {
        deque.moveToLast(node);
    }

    @Override
    public void onLeave(CacheNode<K, V> node) {
        deque.remove(node);
    }

    @Override
    public CacheNode<K, V> selectVictim() {
        return deque.peekFirst();
    }
}
