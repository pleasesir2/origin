package org.playmore.api.cache.multilevel;

/**
 * 侵入式双向链表（{@link CacheNode} 自带的 prev/next 即链表指针，零分配、全部 O(1)）。
 * <p>
 * 供 {@link TierPolicy} 实现组织本层顺序结构：首端 = 最先淘汰端，尾端 = 最近访问端。
 * <b>约束</b>：只能在策略回调内使用（维护锁内，单线程）；一个节点同一时刻只能挂在
 * 一条 {@code IntrusiveDeque} 上（prev/next 只有一组）。
 *
 * @param <K> 键
 * @param <V> 值
 * @author playmore
 */
public final class IntrusiveDeque<K, V> {

    private CacheNode<K, V> first;
    private CacheNode<K, V> last;
    private int size;

    public boolean isEmpty() {
        return first == null;
    }

    public int size() {
        return size;
    }

    public CacheNode<K, V> peekFirst() {
        return first;
    }

    public CacheNode<K, V> peekLast() {
        return last;
    }

    /** 尾插。要求 node 未挂在任何链表上。 */
    public void addLast(CacheNode<K, V> n) {
        n.next = null;
        n.prev = last;
        if (last != null) {
            last.next = n;
        } else {
            first = n;
        }
        last = n;
        size++;
    }

    /** 头插。要求 node 未挂在任何链表上。 */
    public void addFirst(CacheNode<K, V> n) {
        n.prev = null;
        n.next = first;
        if (first != null) {
            first.prev = n;
        } else {
            last = n;
        }
        first = n;
        size++;
    }

    /** 摘除。要求 node 确在本链表上。 */
    public void remove(CacheNode<K, V> n) {
        CacheNode<K, V> p = n.prev;
        CacheNode<K, V> x = n.next;
        if (p != null) {
            p.next = x;
        } else {
            first = x;
        }
        if (x != null) {
            x.prev = p;
        } else {
            last = p;
        }
        n.prev = null;
        n.next = null;
        size--;
    }

    /** 移到尾端（访问晋升）。要求 node 确在本链表上。 */
    public void moveToLast(CacheNode<K, V> n) {
        if (last == n) {
            return;
        }
        remove(n);
        addLast(n);
    }
}
