package org.playmore.common.concurrent.lock;

/**
 * 条带私有 long → LockEntry 开放寻址表（docs/refactor/53 §5.2）。
 * 删除用向后位移，不用墓碑。
 */
final class LongOpenTable {

    private static final float LOAD = 0.5f;
    private static final long GOLDEN = 0x9E3779B97F4A7C15L;

    private long[] keys;
    private LockEntry[] values;
    private boolean[] used;
    private int size;
    private int shift;
    private int mask;

    LongOpenTable() {
        this(16);
    }

    LongOpenTable(int minCapacity) {
        int cap = 1;
        while (cap < minCapacity) {
            cap <<= 1;
        }
        alloc(cap);
    }

    int size() {
        return size;
    }

    LockEntry get(long key) {
        int idx = index(key);
        for (;;) {
            if (!used[idx]) {
                return null;
            }
            if (keys[idx] == key) {
                return values[idx];
            }
            idx = (idx + 1) & mask;
        }
    }

    LockEntry put(long key, LockEntry value) {
        if (size + 1 > (int) (keys.length * LOAD)) {
            resize();
        }
        int idx = index(key);
        for (;;) {
            if (!used[idx]) {
                used[idx] = true;
                keys[idx] = key;
                values[idx] = value;
                size++;
                return null;
            }
            if (keys[idx] == key) {
                LockEntry old = values[idx];
                values[idx] = value;
                return old;
            }
            idx = (idx + 1) & mask;
        }
    }

    LockEntry remove(long key) {
        int idx = index(key);
        for (;;) {
            if (!used[idx]) {
                return null;
            }
            if (keys[idx] == key) {
                LockEntry old = values[idx];
                backwardShift(idx);
                size--;
                return old;
            }
            idx = (idx + 1) & mask;
        }
    }

    void forEach(LongEntryConsumer consumer) {
        for (int i = 0; i < used.length; i++) {
            if (used[i]) {
                consumer.accept(keys[i], values[i]);
            }
        }
    }

    @FunctionalInterface
    interface LongEntryConsumer {
        void accept(long key, LockEntry value);
    }

    private void backwardShift(int hole) {
        used[hole] = false;
        values[hole] = null;
        int idx = (hole + 1) & mask;
        while (used[idx]) {
            int home = index(keys[idx]);
            if (dist(home, hole) < dist(home, idx)) {
                keys[hole] = keys[idx];
                values[hole] = values[idx];
                used[hole] = true;
                used[idx] = false;
                values[idx] = null;
                hole = idx;
            }
            idx = (idx + 1) & mask;
        }
    }

    private int dist(int home, int idx) {
        return (idx - home) & mask;
    }

    private void resize() {
        long[] oldKeys = keys;
        LockEntry[] oldValues = values;
        boolean[] oldUsed = used;
        alloc(keys.length << 1);
        size = 0;
        for (int i = 0; i < oldUsed.length; i++) {
            if (oldUsed[i]) {
                put(oldKeys[i], oldValues[i]);
            }
        }
    }

    private void alloc(int cap) {
        keys = new long[cap];
        values = new LockEntry[cap];
        used = new boolean[cap];
        mask = cap - 1;
        shift = 64 - Integer.numberOfTrailingZeros(cap);
    }

    private int index(long key) {
        long h = key * GOLDEN;
        return (int) (h >>> shift);
    }
}
