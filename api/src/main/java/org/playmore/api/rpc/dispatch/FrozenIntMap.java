package org.playmore.api.rpc.dispatch;

import java.util.Map;

/**
 * 启动期构建、运行期只读的 {@code int → V} 映射（开放寻址 + 线性探测）。
 * <p>
 * 分发链上每条消息都要按 {@code cmdId} 查两张表（路由目标、handler 工厂），
 * 用 {@code Map<Integer, V>} 意味着每次查表都要 {@code Integer.valueOf(cmdId)} ——
 * cmdId 普遍大于 127，超出 Integer 缓存，等于每条消息多一次堆分配。
 * 本结构以 {@code int[]} + {@code Object[]} 存储，查表零装箱零分配。
 * <p>
 * <b>只读语义</b>：构建后不可变，安全发布到任意线程（final 字段 + 构造完成即冻结）。
 * 需要变更时整表重建再 volatile 替换引用，而不是原地改。
 * <p>
 * <b>key 约束</b>：{@code 0} 被保留为空槽哨兵，不允许作为 key（cmdId 从不为 0）。
 *
 * @param <V> 值类型
 * @author zhangpeng
 */
public final class FrozenIntMap<V> {

    private static final FrozenIntMap<?> EMPTY = new FrozenIntMap<>(new int[1], new Object[1], 0);

    private static final int MIN_CAPACITY = 8;

    private final int[] keys;
    private final Object[] values;
    private final int mask;
    private final int size;

    private FrozenIntMap(int[] keys, Object[] values, int size) {
        this.keys = keys;
        this.values = values;
        this.mask = keys.length - 1;
        this.size = size;
    }

    /**
     * 空表（不含任何条目）。
     */
    @SuppressWarnings("unchecked")
    public static <V> FrozenIntMap<V> empty() {
        return (FrozenIntMap<V>) EMPTY;
    }

    /**
     * 由普通 Map 构建冻结表（负载因子 0.5，保证探测链短）。
     *
     * @param entries 源数据（key 不能为 0）
     * @return 冻结表
     * @throws IllegalArgumentException key 为 0 或重复
     */
    public static <V> FrozenIntMap<V> of(Map<Integer, ? extends V> entries) {
        if (entries.isEmpty()) {
            return empty();
        }
        int capacity = MIN_CAPACITY;
        while (capacity < entries.size() * 2) {
            capacity <<= 1;
        }
        int[] keys = new int[capacity];
        Object[] values = new Object[capacity];
        int mask = capacity - 1;
        for (Map.Entry<Integer, ? extends V> e : entries.entrySet()) {
            int key = e.getKey();
            if (key == 0) {
                throw new IllegalArgumentException("key 0 被保留为空槽哨兵，不可作为 cmdId");
            }
            int i = spread(key) & mask;
            while (keys[i] != 0) {
                if (keys[i] == key) {
                    throw new IllegalArgumentException("重复 key: " + key);
                }
                i = (i + 1) & mask;
            }
            keys[i] = key;
            values[i] = e.getValue();
        }
        return new FrozenIntMap<>(keys, values, entries.size());
    }

    /**
     * 查表。
     *
     * @param key 查找键
     * @return 值；未命中返回 null
     */
    @SuppressWarnings("unchecked")
    public V get(int key) {
        int i = spread(key) & mask;
        while (true) {
            int k = keys[i];
            if (k == key) {
                return (V) values[i];
            }
            if (k == 0) {
                return null;
            }
            i = (i + 1) & mask;
        }
    }

    public int size() {
        return size;
    }

    public boolean isEmpty() {
        return size == 0;
    }

    /**
     * 低位雪崩：cmdId 是「协议段 + 段内序号」的连续数字，直接取模会让同一协议段挤在相邻槽位。
     */
    private static int spread(int key) {
        int h = key * 0x9E3779B1;
        return h ^ (h >>> 15);
    }
}
