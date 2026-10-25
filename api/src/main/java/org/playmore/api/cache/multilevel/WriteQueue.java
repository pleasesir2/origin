package org.playmore.api.cache.multilevel;

import java.util.concurrent.atomic.AtomicReference;

/**
 * 「待归位节点」队列：侵入式 MPSC 无锁队列（Vyukov），零分配、<b>永不丢弃</b>。
 * <p>
 * 前台写操作（put / move / pin / unpin / remove）先把意图写进节点的前台字段，
 * 再经 {@link CacheNode#tryMarkQueued()} 去重入队；维护线程出队后按节点<b>当前</b>状态归位。
 * 因为一个节点在队列中至多一份，队列长度天然不超过缓存条目数，无需容量上限。
 * <p>
 * 生产者：任意线程 {@link #push}；消费者：仅持维护锁的线程 {@link #poll}。
 *
 * @param <K> 键
 * @param <V> 值
 * @author playmore
 */
final class WriteQueue<K, V> {

    private final CacheNode<K, V> stub = new CacheNode<>(null, null, -1, 0L);
    private final AtomicReference<CacheNode<K, V>> tail = new AtomicReference<>(stub);
    /** 消费者私有 */
    private CacheNode<K, V> head = stub;

    void push(CacheNode<K, V> n) {
        n.clearQueueNext();                     // 普通写即可：随后的 getAndSet 是全屏障
        CacheNode<K, V> prev = tail.getAndSet(n);
        prev.linkQueueNext(n);                  // release：消费者 volatile 读到 n 时必见 n 的全部前序写
    }

    /** @return 下一个待归位节点；null = 队列空（或生产者正在链接，留到下一轮） */
    CacheNode<K, V> poll() {
        CacheNode<K, V> h = head;
        CacheNode<K, V> next = h.queueNext;
        if (h == stub) {
            if (next == null) {
                return null;
            }
            head = next;
            h = next;
            next = next.queueNext;
        }
        if (next != null) {
            head = next;
            return h;
        }
        if (h != tail.get()) {
            return null;
        }
        push(stub);
        next = h.queueNext;
        if (next != null) {
            head = next;
            return h;
        }
        return null;
    }

    /** 消费者侧判空（维护锁内调用）。 */
    boolean isEmpty() {
        return head == stub && tail.get() == stub;
    }
}
