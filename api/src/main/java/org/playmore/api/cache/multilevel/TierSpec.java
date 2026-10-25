package org.playmore.api.cache.multilevel;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/**
 * 层规格，同时是该层的<b>类型化句柄</b>：构建前配置，{@code build()} 后绑定到所属缓存并冻结，
 * 之后直接用它做落层参数（{@code cache.put(key, value, offline)}），不再出现魔法下标。
 * <p>
 * 一个 {@code TierSpec} 只能属于一个缓存；策略实例由 {@code policyFactory} 在构建时新建，
 * 所以同一规格模板不会让两层共享内部链表。
 *
 * <pre>{@code
 * TierSpec<Long, String> online  = TierSpec.pinned("online");
 * TierSpec<Long, String> offline = TierSpec.<Long, String>priority("offline").maxWeight(75_000);
 * TierSpec<Long, String> lru     = TierSpec.<Long, String>lru("lru").maxWeight(25_000);
 * MultiLevelCache<Long, String> cache = MultiLevelCache.<Long, String>builder()
 *         .addTier(online).addTier(offline).addTier(lru).build();
 * cache.put(roleId, deploymentId, offline, vipScore);
 * }</pre>
 *
 * @param <K> 键
 * @param <V> 值
 * @author playmore
 */
public final class TierSpec<K, V> {

    private final String name;
    private final Supplier<? extends TierPolicy<K, V>> policyFactory;
    private long maxWeight = Long.MAX_VALUE;
    private long idleNanos;
    private UnaryOperator<V> demoter;
    private TierSpec<K, V> promoteTarget;

    /** 绑定后只写一次：先写 index 再 volatile 写 owner，读方先读 owner 即可见 index */
    private int index = -1;
    private volatile MultiLevelCache<K, V> owner;

    private TierSpec(String name, Supplier<? extends TierPolicy<K, V>> policyFactory) {
        this.name = Objects.requireNonNull(name, "name");
        this.policyFactory = Objects.requireNonNull(policyFactory, "policyFactory");
    }

    /** 自定义策略层（每个缓存构建时调用一次 factory 新建策略实例）。 */
    public static <K, V> TierSpec<K, V> of(String name, Supplier<? extends TierPolicy<K, V>> policyFactory) {
        return new TierSpec<>(name, policyFactory);
    }

    /** 驻留层：永不淘汰；第一个驻留层同时是 {@code pin} 的停靠层。 */
    public static <K, V> TierSpec<K, V> pinned(String name) {
        return new TierSpec<>(name, PinnedPolicy::instance);
    }

    /** LRU 层。 */
    public static <K, V> TierSpec<K, V> lru(String name) {
        return new TierSpec<>(name, LruPolicy::new);
    }

    /** 保留优先级层：按节点 priority 从低到高淘汰，同优先级 LRU 决胜。 */
    public static <K, V> TierSpec<K, V> priority(String name) {
        return new TierSpec<>(name, PriorityPolicy::new);
    }

    /** 容量上限（与策略 {@code weigh} 同单位，默认按条数）；驻留层超限只告警。 */
    public TierSpec<K, V> maxWeight(long max) {
        checkMutable();
        if (max < 0) {
            throw new IllegalArgumentException("maxWeight 不能为负: " + max);
        }
        this.maxWeight = max;
        return this;
    }

    /**
     * 空闲过期：在本层停留且未被访问超过该时长即真淘汰（钉住中的节点不受影响）。
     * 计时起点 = 最近一次访问或进入本层；null / 0 = 不按空闲过期。
     */
    public TierSpec<K, V> expireAfterAccess(Duration idle) {
        checkMutable();
        this.idleNanos = idle == null ? 0L : Math.max(0L, idle.toNanos());
        return this;
    }

    /** 入层瘦身器：上层牺牲者降级进入本层时变换值（如只留轻量表示）。必须快速、无副作用。 */
    public TierSpec<K, V> demoter(UnaryOperator<V> demoter) {
        checkMutable();
        this.demoter = demoter;
        return this;
    }

    /** 回升：本层节点被读取时移回 target 层（target 必须是同一缓存里的另一可淘汰层）。 */
    public TierSpec<K, V> promoteOnAccess(TierSpec<K, V> target) {
        checkMutable();
        this.promoteTarget = Objects.requireNonNull(target, "target");
        return this;
    }

    public String name() {
        return name;
    }

    @Override
    public String toString() {
        return name;
    }

    // ======================== 包内：构建与绑定 ========================

    Supplier<? extends TierPolicy<K, V>> policyFactory() {
        return policyFactory;
    }

    long capacity() {
        return maxWeight;
    }

    long idleNanos() {
        return idleNanos;
    }

    UnaryOperator<V> demoterFn() {
        return demoter;
    }

    TierSpec<K, V> promoteTarget() {
        return promoteTarget;
    }

    boolean isBound() {
        return owner != null;
    }

    void bind(MultiLevelCache<K, V> cache, int tierIndex) {
        this.index = tierIndex;
        this.owner = cache;
    }

    /** 本层在 cache 中的下标；不属于该缓存时抛 IllegalArgumentException。 */
    int indexIn(MultiLevelCache<K, V> cache) {
        if (owner != cache) {
            throw new IllegalArgumentException("层 " + name + " 不属于缓存 " + cache.name());
        }
        return index;
    }

    private void checkMutable() {
        if (owner != null) {
            throw new IllegalStateException("层 " + name + " 已绑定到缓存，规格不可再修改");
        }
    }
}
