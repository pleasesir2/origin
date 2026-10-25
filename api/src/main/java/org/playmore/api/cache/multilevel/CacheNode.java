package org.playmore.api.cache.multilevel;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * 多级缓存节点：所有层共享的条目载体（每个 key 同一时刻至多一个存活节点）。
 * <p>
 * <b>字段分两类</b>（并发正确性的基石）：
 * <ul>
 *   <li><b>前台字段</b>（volatile / CAS，任意线程读写，修改<b>立即生效</b>）：
 *       {@code value}、钉住计数与退役标记 {@code state}、期望落层 {@code homeTier}、
 *       保留优先级 {@code priority}，以及写队列标记 {@code queued}/{@code queueNext}；</li>
 *   <li><b>维护字段</b>（普通字段，只在缓存维护锁内读写）：所在层 {@code tier}、容量权重、
 *       访问时间、侵入式链表指针、策略私有槽。前台从不触碰顺序结构，
 *       维护线程只是让顺序结构「追上」前台已经生效的状态。</li>
 * </ul>
 * <b>钉住即硬保证</b>：{@code state} 上的钉住计数与退役 CAS 互斥——维护线程真淘汰前必须把
 * {@code state} 从 0 CAS 成退役，钉住中的节点这一步必然失败，因此「钉住 → 绝不淘汰」不依赖
 * 任何记录的投递时序。
 * <p>
 * {@link TierPolicy} 实现只在维护锁内被回调，可读本类的公开访问器，可自由读写
 * {@link #policyData()}，并用 {@link IntrusiveDeque} 组织本层顺序结构。
 *
 * @param <K> 键
 * @param <V> 值
 * @author playmore
 */
public final class CacheNode<K, V> extends NodeFrontPad<K, V> {

    /** {@code state} 取值：已退役（已从索引移除或正被移除），不可再钉住/写入 */
    static final int RETIRED = -1;
    /** 读热度位（最高正数位）：前台读命中时置位，与 {@link #tryRetire()} 在同一 {@code state} 字上 CAS 互斥 */
    static final int READ_BIT = 1 << 30;
    /** 钉住计数掩码（低 30 位） */
    static final int PIN_MASK = READ_BIT - 1;

    private static final VarHandle STATE;
    private static final VarHandle HOME;
    private static final VarHandle VALUE;
    private static final VarHandle QUEUED;
    private static final VarHandle QUEUE_NEXT;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            STATE = lookup.findVarHandle(NodeFront.class, "state", int.class);
            HOME = lookup.findVarHandle(NodeFront.class, "homeTier", int.class);
            VALUE = lookup.findVarHandle(NodeFront.class, "value", Object.class);
            QUEUED = lookup.findVarHandle(NodeFront.class, "queued", boolean.class);
            QUEUE_NEXT = lookup.findVarHandle(NodeFront.class, "queueNext", CacheNode.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    // ======================== 维护字段（仅维护锁内写，与前台字段隔开缓存行） ========================

    /** 当前所在层下标；-1 = 未挂层（新建 / 已摘除）。volatile 仅为诊断读可见 */
    volatile int tier = -1;
    long weight;
    long accessTime;
    Object policyData;
    /** 策略顺序结构指针（{@link IntrusiveDeque}） */
    CacheNode<K, V> prev;
    CacheNode<K, V> next;
    /** 框架访问序指针（空闲过期用，与策略顺序结构互不干扰） */
    CacheNode<K, V> accessPrev;
    CacheNode<K, V> accessNext;

    CacheNode(K key, V value, int homeTier, long priority) {
        super(key, value, homeTier, priority);
    }

    // ======================== 公开只读视图（供 TierPolicy 使用） ========================

    public K key() {
        return key;
    }

    public V value() {
        return value;
    }

    /** 保留优先级：越大越晚被淘汰（{@code TierSpec.priority} 层按它分桶）。 */
    public long priority() {
        return priority;
    }

    /** 容量记账权重（{@link TierPolicy#weigh} 的结果）。 */
    public long weight() {
        return weight;
    }

    /** 最近一次访问/进入本层的时间（{@link System#nanoTime()}，维护线程记录）。 */
    public long accessTime() {
        return accessTime;
    }

    public boolean pinned() {
        return pinCount() > 0;
    }

    /** 策略私有槽：仅当前所在层的策略在回调内读写；节点离层时框架清空。 */
    public Object policyData() {
        return policyData;
    }

    public void policyData(Object data) {
        this.policyData = data;
    }

    // ======================== 包内原子操作 ========================

    int pinCount() {
        int s = state;
        return s < 0 ? 0 : (s & PIN_MASK);
    }

    boolean isRetired() {
        return state < 0;
    }

    /** 钉住计数 +1（保留读热度位）。@return 加之前的钉住计数；-1 = 已退役 */
    int tryPin() {
        for (;;) {
            int s = state;
            if (s < 0) {
                return -1;
            }
            int pins = s & PIN_MASK;
            if (pins == PIN_MASK) {
                throw new IllegalStateException("pinCount overflow: key=" + key);
            }
            if (STATE.compareAndSet(this, s, s + 1)) {
                return pins;
            }
        }
    }

    /** 钉住计数 -1（保留读热度位）。@return 减之前的钉住计数；0 = 本就未钉住，-1 = 已退役 */
    int tryUnpin() {
        for (;;) {
            int s = state;
            if (s < 0) {
                return -1;
            }
            int pins = s & PIN_MASK;
            if (pins == 0) {
                return 0;
            }
            if (STATE.compareAndSet(this, s, s - 1)) {
                return pins;
            }
        }
    }

    /**
     * 前台读命中标记：与 {@link #tryRetire()} 在同一 {@code state} 字上 CAS 互斥。
     * <ul>
     *   <li>若节点已退役（{@code s < 0}），返回 {@code false}（调用方视为未命中，绝不返回正在卸载的旧值）；</li>
     *   <li>若 {@link #READ_BIT} 已置位，仅一次 volatile 读即返回 {@code true}（零 CAS、不脏缓存行）；</li>
     *   <li>否则 CAS 置上 {@link #READ_BIT}，使维护线程在消化该次读访问前无法将其退役（中断淘汰）。</li>
     * </ul>
     */
    boolean tryTouchRead() {
        for (;;) {
            int s = state;
            if (s < 0) {
                return false;
            }
            if ((s & READ_BIT) != 0) {
                return true;
            }
            if (STATE.compareAndSet(this, s, s | READ_BIT)) {
                return true;
            }
        }
    }

    /**
     * 维护线程消费读热度位。
     *
     * @return true = 存在尚未消化的前台读访问（维护线程据此中断本次淘汰并刷新访问序）
     */
    boolean consumeReadBit() {
        for (;;) {
            int s = state;
            if (s < 0 || (s & READ_BIT) == 0) {
                return false;
            }
            if (STATE.compareAndSet(this, s, s & ~READ_BIT)) {
                return true;
            }
        }
    }

    /** 仅未钉住且无未消化读热度的存活节点能退役（容量/过期淘汰；state==0 即 pins==0 && READ_BIT==0）。 */
    boolean tryRetire() {
        return STATE.compareAndSet(this, 0, RETIRED);
    }

    /** 无条件退役（显式移除优先于钉住）。 */
    void forceRetire() {
        STATE.setVolatile(this, RETIRED);
    }

    boolean casHome(int expect, int update) {
        return HOME.compareAndSet(this, expect, update);
    }

    boolean casValue(V expect, V update) {
        return VALUE.compareAndSet(this, expect, update);
    }

    boolean tryMarkQueued() {
        return !queued && QUEUED.compareAndSet(this, false, true);
    }

    void clearQueued() {
        queued = false;
    }

    void clearQueueNext() {
        QUEUE_NEXT.set(this, null);
    }

    void linkQueueNext(CacheNode<K, V> n) {
        QUEUE_NEXT.setRelease(this, n);
    }

    @Override
    public String toString() {
        return "CacheNode{key=" + key + ", tier=" + tier + ", state=" + state + '}';
    }
}

/**
 * 节点前台字段：读线程只碰这一段。经父类声明保证布局在维护字段之前，
 * 再由 {@link NodeFrontPad} 隔开一条缓存行，维护线程重排链表时不会让读线程的缓存行失效。
 */
abstract class NodeFront<K, V> {

    final K key;
    volatile V value;
    /** {@code >= 0} = 钉住计数；{@link CacheNode#RETIRED} = 已退役 */
    volatile int state;
    /** 未钉住时节点应在的层（put/move 写入；维护线程降级/回升经 CAS 改写） */
    volatile int homeTier;
    /** 保留优先级（越大越晚淘汰），由调用方在自己的线程上算好传入 */
    volatile long priority;
    /** 是否已在写队列中（去重：一个节点在队列里至多一份） */
    volatile boolean queued;
    /** 写队列侵入链指针（{@link WriteQueue}） */
    volatile CacheNode<K, V> queueNext;

    NodeFront(K key, V value, int homeTier, long priority) {
        this.key = key;
        this.value = value;
        this.homeTier = homeTier;
        this.priority = priority;
    }
}

abstract class NodeFrontPad<K, V> extends NodeFront<K, V> {

    long p00, p01, p02, p03, p04, p05, p06, p07;

    NodeFrontPad(K key, V value, int homeTier, long priority) {
        super(key, value, homeTier, priority);
    }
}
