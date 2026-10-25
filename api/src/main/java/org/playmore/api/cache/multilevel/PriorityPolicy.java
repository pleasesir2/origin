package org.playmore.api.cache.multilevel;

import java.util.Map;
import java.util.TreeMap;

/**
 * 保留优先级策略（离线层）：按节点的 {@link CacheNode#priority()} 分桶，
 * <b>桶间</b>从最低优先级开始淘汰，<b>桶内</b>按 LRU 决胜。
 * <p>
 * 优先级是调用方在自己线程上算好传进来的数据（{@code rank} / {@code put(..., priority)}），
 * 策略不回调业务函数，也就不会在维护线程上跨线程读业务状态。
 * <p>
 * 复杂度：访问 / 桶内归位 O(1)（节点的 policyData 直接指向所在桶）；
 * 选牺牲者 O(1)（缓存最低桶）；进入新优先级桶或桶清空时 O(log 桶数)。
 *
 * @param <K> 键
 * @param <V> 值
 * @author playmore
 */
final class PriorityPolicy<K, V> implements TierPolicy<K, V> {

    private static final class Bucket<K, V> {
        final long priority;
        final IntrusiveDeque<K, V> deque = new IntrusiveDeque<>();

        Bucket(long priority) {
            this.priority = priority;
        }
    }

    private final TreeMap<Long, Bucket<K, V>> buckets = new TreeMap<>();
    /** 最低优先级桶（selectVictim 直接取） */
    private Bucket<K, V> lowest;
    /** 最近进入的桶：同优先级批量进入时省去 TreeMap 查找与装箱 */
    private Bucket<K, V> recent;

    @Override
    public void onEnter(CacheNode<K, V> node) {
        Bucket<K, V> b = bucketFor(node.priority());
        b.deque.addLast(node);
        node.policyData(b);
    }

    @Override
    public void onAccess(CacheNode<K, V> node) {
        bucketOf(node).deque.moveToLast(node);
    }

    @Override
    public void onUpdate(CacheNode<K, V> node) {
        Bucket<K, V> b = bucketOf(node);
        if (b.priority == node.priority()) {
            b.deque.moveToLast(node);
        } else {
            detach(node, b);
            onEnter(node);
        }
    }

    @Override
    public void onLeave(CacheNode<K, V> node) {
        detach(node, bucketOf(node));
    }

    @Override
    public CacheNode<K, V> selectVictim() {
        return lowest == null ? null : lowest.deque.peekFirst();
    }

    @SuppressWarnings("unchecked")
    private Bucket<K, V> bucketOf(CacheNode<K, V> node) {
        return (Bucket<K, V>) node.policyData();
    }

    private Bucket<K, V> bucketFor(long priority) {
        Bucket<K, V> b = recent;
        if (b != null && b.priority == priority) {
            return b;
        }
        b = buckets.get(priority);
        if (b == null) {
            b = new Bucket<>(priority);
            buckets.put(priority, b);
            if (lowest == null || priority < lowest.priority) {
                lowest = b;
            }
        }
        recent = b;
        return b;
    }

    private void detach(CacheNode<K, V> node, Bucket<K, V> b) {
        b.deque.remove(node);
        node.policyData(null);
        if (!b.deque.isEmpty()) {
            return;
        }
        buckets.remove(b.priority);
        if (recent == b) {
            recent = null;
        }
        if (lowest == b) {
            Map.Entry<Long, Bucket<K, V>> e = buckets.firstEntry();
            lowest = e == null ? null : e.getValue();
        }
    }
}
