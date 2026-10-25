package org.playmore.api.cache.multilevel;

/**
 * 层淘汰策略 SPI：<b>每一层用什么策略由业务决定</b>，框架负责索引、降级链、钉住、
 * 空闲过期、容量水位与并发骨架。
 * <p>
 * <b>线程模型</b>：全部回调都在该缓存的维护锁内串行执行（同一时刻至多一个线程），
 * 实现内可用任意普通数据结构、无需同步；回调必须快速返回，禁止阻塞、禁止回调缓存自身。
 * <p>
 * <b>职责边界</b>：策略只回答「本层谁先走」（{@link #selectVictim}）。
 * 走去哪（降级到下一可淘汰层 / 真淘汰）、钉住否决、空闲过期由框架统一处理；
 * 策略不得自行移除节点，节点离层时框架必然回调 {@link #onLeave}。
 * <p>
 * 内置：{@code TierSpec.pinned}（永不淘汰）/ {@code TierSpec.lru} /
 * {@code TierSpec.priority}（保留优先级分桶 + 桶内 LRU）。自定义策略经
 * {@code TierSpec.of(name, MyPolicy::new)} 接入，顺序结构可直接用 {@link IntrusiveDeque}。
 *
 * @param <K> 键
 * @param <V> 值
 * @author playmore
 */
public interface TierPolicy<K, V> {

    /**
     * 容量记账权重（与层的 {@code maxWeight} 同单位）。默认 1 = 按条数记账。
     * 只决定「占多少容量」，与淘汰先后无关；负数按 0 计。
     */
    default long weigh(K key, V value) {
        return 1L;
    }

    /**
     * 本层是否可淘汰。false = 驻留层：不参与降级链、不做容量收缩与空闲过期；
     * 第一个驻留层同时是 {@code pin} 的停靠层。
     */
    default boolean evictable() {
        return true;
    }

    /**
     * {@link #selectVictim} 是否恒为本层最久未访问的节点（如 LRU）。
     * true 时框架直接用它做空闲过期；false 时框架额外维护一条访问序链，保证过期精确。
     */
    default boolean accessOrdered() {
        return false;
    }

    /** 节点进入本层（{@code weight}/{@code accessTime} 已就绪）。 */
    void onEnter(CacheNode<K, V> node);

    /** 节点被读取（读记录消化时回调）。 */
    void onAccess(CacheNode<K, V> node);

    /**
     * 节点在本层内被原地写入（值 / 保留优先级变化，或显式 put/move 到当前层）。
     * 默认视同一次访问；按值或优先级排序的策略应在这里重新归位。
     */
    default void onUpdate(CacheNode<K, V> node) {
        onAccess(node);
    }

    /** 节点离开本层（降级 / 挪层 / 钉住停靠 / 真淘汰 / 显式移除）。 */
    void onLeave(CacheNode<K, V> node);

    /**
     * 本层下一个牺牲者（不移除；框架随后必然 onLeave 它，或因钉住把它移走）。
     *
     * @return 牺牲者；null = 本层当前无可淘汰节点
     */
    CacheNode<K, V> selectVictim();
}
