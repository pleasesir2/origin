package org.playmore.common.util;

import java.util.Collection;
import java.util.Map;

/**
 * JVM 内存估算工具（基于 OpenJDK HotSpot 对象布局规则，纯计算，零依赖）
 * <p>
 * <b>设计目标</b>：在不引入 JOL / Instrumentation 等重量级工具的前提下，
 * 提供足够精确的内存占用估算，用于 Metrics Gauge 和性能分析。
 * <p>
 * <b>假设</b>：
 * <ul>
 *   <li>64 位 JVM + 压缩指针（CompressedOops，堆 < 32GB 时默认开启）</li>
 *   <li>对象头 = 12 字节（Mark Word 8B + Klass Pointer 4B）</li>
 *   <li>数组头 = 16 字节（对象头 12B + length 4B）</li>
 *   <li>对象大小按 8 字节对齐</li>
 *   <li>引用大小 = 4 字节（压缩指针）</li>
 * </ul>
 * <p>
 * <b>精度说明</b>：
 * 估算值与实际值的误差通常在 10% 以内，对于 Gauge 监控场景完全够用。
 * 如需精确值，请使用 {@code -XX:NativeMemoryTracking=summary} + {@code jcmd VM.native_memory}。
 * <p>
 * <b>性能开销</b>：纯算术运算，单次调用 < 1μs，适合在 Metrics scrape 时调用。
 *
 * @author zhangpeng
 */
public final class JvmMemoryEstimator {

    // ==================== 常量（64-bit HotSpot + CompressedOops） ====================

    /** 对象头大小（Mark Word 8B + Klass Pointer 4B） */
    public static final int OBJECT_HEADER = 12;

    /** 数组头大小（对象头 12B + length 4B） */
    public static final int ARRAY_HEADER = 16;

    /** 引用大小（压缩指针 4B） */
    public static final int REFERENCE_SIZE = 4;

    /** 对齐粒度 */
    public static final int ALIGNMENT = 8;

    // ==================== 基本类型大小 ====================

    public static final int BOOLEAN_SIZE = 1;
    public static final int BYTE_SIZE = 1;
    public static final int CHAR_SIZE = 2;
    public static final int SHORT_SIZE = 2;
    public static final int INT_SIZE = 4;
    public static final int FLOAT_SIZE = 4;
    public static final int LONG_SIZE = 8;
    public static final int DOUBLE_SIZE = 8;

    private JvmMemoryEstimator() {
    }

    // ==================== 对齐工具 ====================

    /**
     * 按 8 字节对齐。
     */
    public static long align(long size) {
        return (size + ALIGNMENT - 1) & ~(ALIGNMENT - 1);
    }

    // ==================== 空对象 / 空数组 ====================

    /**
     * 一个空对象的大小（对象头 + 对齐 = 16B）。
     */
    public static long emptyObject() {
        return align(OBJECT_HEADER);
    }

    /**
     * 一个空数组的大小（数组头 + 对齐 = 16B）。
     */
    public static long emptyArray() {
        return align(ARRAY_HEADER);
    }

    // ==================== 基本类型数组 ====================

    /**
     * 估算 byte[] / boolean[] 的大小。
     */
    public static long byteArraySize(int length) {
        return align(ARRAY_HEADER + (long) length * BYTE_SIZE);
    }

    /**
     * 估算 int[] / float[] 的大小。
     */
    public static long intArraySize(int length) {
        return align(ARRAY_HEADER + (long) length * INT_SIZE);
    }

    /**
     * 估算 long[] / double[] 的大小。
     */
    public static long longArraySize(int length) {
        return align(ARRAY_HEADER + (long) length * LONG_SIZE);
    }

    /**
     * 估算 Object[] / 引用数组的大小（不含引用指向的对象）。
     */
    public static long refArraySize(int length) {
        return align(ARRAY_HEADER + (long) length * REFERENCE_SIZE);
    }

    // ==================== 常用对象 ====================

    /**
     * 估算一个 String 对象的浅大小（不含 char[]/byte[] 内容）。
     * <p>
     * Java 9+ Compact Strings：String 内部是 byte[] + coder(byte)。
     * String 对象本身 = 对象头(12) + byte[] ref(4) + coder(1) + hash(4) + hashIsZero(1) = 22 → 对齐 24B
     */
    public static long stringShallow() {
        return 24L;
    }

    /**
     * 估算一个 String 对象的深大小（含 byte[] 内容）。
     *
     * @param charCount 字符数（Latin1 字符 1 字节/个，非 Latin1 字符 2 字节/个）
     * @param isLatin1  是否全部是 Latin1 字符
     */
    public static long stringDeep(int charCount, boolean isLatin1) {
        int bytesPerChar = isLatin1 ? 1 : 2;
        return stringShallow() + byteArraySize(charCount * bytesPerChar);
    }

    /**
     * 估算一个 String 对象的深大小（假设 Latin1 编码）。
     */
    public static long stringDeep(int charCount) {
        return stringDeep(charCount, true);
    }

    // ==================== HashMap ====================

    /**
     * 估算 HashMap 的内存占用（浅 + Node 数组 + 所有 Node 对象壳）。
     * <p>
     * 不含 key/value 对象本身的大小（因为类型不确定）。
     * <p>
     * HashMap 内部结构：
     * <ul>
     *   <li>HashMap 对象本身：对象头(12) + 6 个 int/float 字段(24) + 3 个引用(12) = 48 → 对齐 48B</li>
     *   <li>Node[] table：数组头(16) + capacity * 4B（引用）</li>
     *   <li>每个 Node：对象头(12) + hash(4) + key ref(4) + value ref(4) + next ref(4) = 28 → 对齐 32B</li>
     * </ul>
     *
     * @param size     当前元素数量
     * @param capacity 内部数组容量（通常是 >= size 的最小 2 的幂）
     * @return 估算字节数（不含 key/value 对象）
     */
    public static long hashMapShallow(int size, int capacity) {
        long mapObj = 48L;                              // HashMap 对象本身
        long table = refArraySize(capacity);            // Node[] table
        long nodes = (long) size * align(32);           // 每个 Node 32B
        return mapObj + table + nodes;
    }

    /**
     * 估算 HashMap 的内存占用（自动推算 capacity）。
     */
    public static long hashMapShallow(int size) {
        int capacity = tableSizeFor(size);
        return hashMapShallow(size, capacity);
    }

    // ==================== ConcurrentHashMap ====================

    /**
     * 估算 ConcurrentHashMap 的内存占用（浅 + Node 数组 + 所有 Node 对象壳）。
     * <p>
     * ConcurrentHashMap.Node 与 HashMap.Node 结构类似，但 CHM 对象本身更大（更多字段）。
     *
     * @param size     当前元素数量
     * @param capacity 内部数组容量
     * @return 估算字节数（不含 key/value 对象）
     */
    public static long concurrentHashMapShallow(int size, int capacity) {
        long mapObj = 64L;                              // CHM 对象本身（比 HashMap 多一些字段）
        long table = refArraySize(capacity);            // Node[] table
        long nodes = (long) size * align(32);           // 每个 Node 32B
        return mapObj + table + nodes;
    }

    /**
     * 估算 ConcurrentHashMap 的内存占用（自动推算 capacity）。
     */
    public static long concurrentHashMapShallow(int size) {
        int capacity = tableSizeFor(size);
        return concurrentHashMapShallow(size, capacity);
    }

    // ==================== ArrayList ====================

    /**
     * 估算 ArrayList 的内存占用（浅 + 内部 Object[] 数组壳）。
     * <p>
     * ArrayList 对象本身：对象头(12) + size(4) + elementData ref(4) = 20 → 对齐 24B
     *
     * @param size     当前元素数量
     * @param capacity 内部数组容量
     * @return 估算字节数（不含元素对象本身）
     */
    public static long arrayListShallow(int size, int capacity) {
        long listObj = 24L;
        long array = refArraySize(capacity);
        return listObj + array;
    }

    /**
     * 估算 ArrayList 的内存占用（capacity = size * 1.5 向上取整，模拟默认扩容策略）。
     */
    public static long arrayListShallow(int size) {
        int capacity = Math.max(10, size + (size >> 1));
        return arrayListShallow(size, capacity);
    }

    // ==================== HashSet ====================

    /**
     * 估算 HashSet 的内存占用（内部是 HashMap，value 固定为 PRESENT 单例）。
     *
     * @param size 当前元素数量
     * @return 估算字节数（不含元素对象本身）
     */
    public static long hashSetShallow(int size) {
        long setObj = emptyObject() + REFERENCE_SIZE;   // HashSet 对象 + map 引用
        return align(setObj) + hashMapShallow(size);
    }

    // ==================== 聚合估算 ====================

    /**
     * 估算一个 Collection 的总浅大小（容器壳 + 元素数量 × 每个元素的估算大小）。
     *
     * @param collection       集合
     * @param perElementBytes  每个元素的估算字节数
     * @return 估算总字节数
     */
    public static long collectionDeep(Collection<?> collection, long perElementBytes) {
        if (collection == null) {
            return 0;
        }
        int size = collection.size();
        long containerShallow = arrayListShallow(size);
        return containerShallow + size * perElementBytes;
    }

    /**
     * 估算一个 Map 的总浅大小（容器壳 + 元素数量 × 每个 entry 的估算大小）。
     *
     * @param map             Map
     * @param perEntryBytes   每个 entry（key + value）的估算字节数
     * @return 估算总字节数
     */
    public static long mapDeep(Map<?, ?> map, long perEntryBytes) {
        if (map == null) {
            return 0;
        }
        int size = map.size();
        long containerShallow = hashMapShallow(size);
        return containerShallow + size * perEntryBytes;
    }

    // ==================== 格式化输出 ====================

    /**
     * 将字节数格式化为人类可读的字符串（如 "1.5 MB"）。
     */
    public static String humanReadable(long bytes) {
        if (bytes < 1024) {
            return bytes + " B";
        } else if (bytes < 1024 * 1024) {
            return String.format("%.1f KB", bytes / 1024.0);
        } else if (bytes < 1024L * 1024 * 1024) {
            return String.format("%.1f MB", bytes / (1024.0 * 1024));
        } else {
            return String.format("%.2f GB", bytes / (1024.0 * 1024 * 1024));
        }
    }

    // ==================== 内部工具 ====================

    /**
     * 计算 HashMap 内部 table 容量（>= cap 的最小 2 的幂，与 HashMap.tableSizeFor 一致）。
     */
    private static int tableSizeFor(int cap) {
        int n = -1 >>> Integer.numberOfLeadingZeros(cap - 1);
        return (n < 0) ? 1 : (n >= (1 << 30)) ? (1 << 30) : n + 1;
    }
}
