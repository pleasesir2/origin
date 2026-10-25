package org.playmore.api.cache.multilevel;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Consumer;

/**
 * 条带化、有损的读记录缓冲（多生产者 = 任意读线程，单消费者 = 持维护锁的线程）。
 * <p>
 * 读线程按线程 id 散列到条带，各条带独立领位，避免所有读线程 CAS 同一个计数器；
 * 条带内 head/tail 与相邻条带之间都做了缓存行填充。
 * <p>
 * <b>有损</b>：条带满或领位竞争失败时直接丢弃，只让 LRU/访问序变钝，不影响正确性
 * （查找与淘汰判定都以索引和节点状态为准）。结构性写入走不丢失的 {@link WriteQueue}。
 *
 * @param <E> 记录类型
 * @author playmore
 */
final class ReadBuffer<E> {

    private static final int STRIPE_CAPACITY = 32;
    private static final int STRIPE_MASK = STRIPE_CAPACITY - 1;
    private static final int OFFER_ATTEMPTS = 3;
    private static final int MAX_STRIPES = 64;

    private final Stripe<E>[] stripes;
    private final int mask;

    @SuppressWarnings("unchecked")
    ReadBuffer() {
        int want = Math.min(MAX_STRIPES, Runtime.getRuntime().availableProcessors() * 2);
        int n = Integer.highestOneBit(Math.max(1, want - 1)) << 1;
        stripes = (Stripe<E>[]) new Stripe<?>[n];
        for (int i = 0; i < n; i++) {
            stripes[i] = new Stripe<>();
        }
        mask = n - 1;
    }

    /**
     * 投递一条读记录（无锁、不阻塞）。条带已满时直接丢弃，不触碰任何共享状态。
     *
     * @return true = 本次投递恰好填满条带，调用方应调度一次维护（每次填满只有一个调用方收到 true）
     */
    boolean offer(E e) {
        Stripe<E> s = stripes[stripeIndex()];
        for (int i = 0; i < OFFER_ATTEMPTS; i++) {
            int r = s.offer(e);
            if (r == Stripe.SUCCESS) {
                return false;
            }
            if (r == Stripe.FILLED) {
                return true;
            }
            if (r == Stripe.FULL) {
                break;
            }
        }
        s.drop();
        return false;
    }

    /** 消化全部条带（仅维护锁内调用）。 */
    void drainTo(Consumer<E> consumer) {
        for (Stripe<E> s : stripes) {
            s.drainTo(consumer);
        }
    }

    /** 累计投递次数（含丢弃）——即读命中次数，免去热路径上再维护一个共享计数器。 */
    long offered() {
        long sum = 0;
        for (Stripe<E> s : stripes) {
            sum += s.tail + s.dropped;
        }
        return sum;
    }

    long dropped() {
        long sum = 0;
        for (Stripe<E> s : stripes) {
            sum += s.dropped;
        }
        return sum;
    }

    private int stripeIndex() {
        long id = Thread.currentThread().threadId();
        int h = (int) (id ^ (id >>> 32)) * 0x9E3779B9;
        return (h ^ (h >>> 16)) & mask;
    }

    // ---- 缓存行填充：head、tail 各占独立缓存行，条带对象之间也隔开 ----

    abstract static class PadHead {
        long p00, p01, p02, p03, p04, p05, p06, p07;
    }

    abstract static class HeadField extends PadHead {
        volatile long head;
    }

    abstract static class PadTail extends HeadField {
        long p10, p11, p12, p13, p14, p15, p16, p17;
    }

    abstract static class TailField extends PadTail {
        volatile long tail;
        /** 与 tail 同缓存行：只有已在争用 tail 的生产者会写它，不额外引入共享 */
        volatile long dropped;
    }

    abstract static class PadEnd extends TailField {
        long p20, p21, p22, p23, p24, p25, p26, p27;
    }

    static final class Stripe<E> extends PadEnd {

        static final int SUCCESS = 0;
        /** 投递成功且恰好填满 */
        static final int FILLED = 1;
        static final int FULL = 2;
        static final int FAILED = 3;

        private static final VarHandle TAIL;
        private static final VarHandle DROPPED;

        static {
            try {
                MethodHandles.Lookup lookup = MethodHandles.lookup();
                TAIL = lookup.findVarHandle(TailField.class, "tail", long.class);
                DROPPED = lookup.findVarHandle(TailField.class, "dropped", long.class);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        private final AtomicReferenceArray<E> slots = new AtomicReferenceArray<>(STRIPE_CAPACITY);

        int offer(E e) {
            long t = tail;
            long h = head;
            if (t - h >= STRIPE_CAPACITY) {
                return FULL;
            }
            if (!TAIL.compareAndSet(this, t, t + 1)) {
                return FAILED;
            }
            slots.lazySet((int) (t & STRIPE_MASK), e);
            return t + 1 - h >= STRIPE_CAPACITY ? FILLED : SUCCESS;
        }

        void drop() {
            DROPPED.getAndAdd(this, 1L);
        }

        void drainTo(Consumer<E> consumer) {
            long h = head;
            long t = tail;
            while (h < t) {
                int idx = (int) (h & STRIPE_MASK);
                E e = slots.get(idx);
                if (e == null) {
                    break;                                  // 已领位未发布：留到下一轮
                }
                slots.lazySet(idx, null);
                consumer.accept(e);
                h++;
            }
            head = h;
        }
    }
}
