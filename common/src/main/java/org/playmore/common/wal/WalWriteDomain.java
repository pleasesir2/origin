package org.playmore.common.wal;

import com.lmax.disruptor.EventFactory;
import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.InsufficientCapacityException;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.dsl.Disruptor;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.DisruptorMetric;

import java.io.IOException;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

/**
 * WAL 专用单写线程域 —— 把 fsync 从地图 tick 的 EVENT_LOOP 调用链中剥离（doc/42 PR-I 后续加固）。
 * <p>
 * <b>内核 = LMAX Disruptor</b>（与项目 {@code TaskDisruptor}/{@code OneServerDisruptor} 同族，
 * 这里直接用 com.lmax 原生 API——common 模块禁止依赖 org.playmore.api.*）：
 * <ul>
 *   <li><b>单消费者</b>：所有 WAL 写入任务在一个专用线程内 FIFO 串行执行，
 *       文件追加顺序 = 提交顺序（同 key 的业务写入方是单线程 Actor，天然保序）；
 *       {@link WalWriter} 的内部锁退化为防御性兜底；</li>
 *   <li><b>尝试抛入（fail-fast 背压）</b>：{@link RingBuffer#tryNext()} 一次 CAS 尝试，
 *       环满立即抛 {@link InsufficientCapacityException} → {@code submit} 返回
 *       {@link WalWriteBusyException} 失败 Future，不阻塞提交线程（调用方在 EVENT_LOOP 上）、
 *       不做无限积压，由调用方保留脏状态下拍重试；</li>
 *   <li><b>group commit</b>：任务粒度 = 一个批次（整批写完后一次 flush + fsync），
 *       地图侧每 tick 至多一个在途批次，fsync 次数与批次数同阶；</li>
 *   <li><b>持久化确认</b>：任务成功（写入 + fsync 完成）后 Future 才 succeed，
 *       调用方以此作为「WAL 先行」的落点——之后才允许派发数据库请求。</li>
 * </ul>
 * <p>
 * <b>生命周期</b>：显式两段式——构造只分配，{@link #start()} 启动消费线程；
 * 生产路径由 {@code WalWriteDomainComponent}（components.conf 装配）控制启停，
 * {@code MapDbWalStore} 注入共享域；测试路径 {@code MapDbWalStore(Path)} 自建并自启。
 * {@link #close()} 优雅排空（等待已发布任务全部消费完成），超时强制 halt。
 * <p>
 * <b>线程模型</b>：{@link #submit} 线程安全（任意线程可调）；任务体只在写线程执行；
 * Future 回调在写线程触发，调用方需自行 hop 回自身 Actor context。
 *
 * @author playmore
 */
public final class WalWriteDomain implements AutoCloseable {

    private static final Logger log = LogManager.getLogger(WalWriteDomain.class);

    /** 默认环容量（任务粒度 = 批次，64 个批次 ≈ 6400 条记录的缓冲上限；Disruptor 要求 2 的幂）。 */
    public static final int DEFAULT_CAPACITY = 64;

    /**
     * close 时优雅排空的等待上限。必须大于 {@link WalDurabilityBudget#CHECKPOINT_AWAIT_MS}，
     * 否则停服末尾提交的 checkpoint 会在写线程 halt 时被掐断。
     */
    private static final long SHUTDOWN_TIMEOUT_MS = WalDurabilityBudget.DOMAIN_SHUTDOWN_MS;

    /** 指标标签：写入域标识（与 TaskDisruptor 的 disruptor 标签同形）。 */
    private static final String[] METRIC_TAGS = {"disruptor", "wal-write-domain"};

    private final String name;
    private final Disruptor<TaskEvent> disruptor;
    private volatile RingBuffer<TaskEvent> ringBuffer;
    private volatile boolean closed;

    /** 环槽位事件（预分配复用；执行后清引用防泄漏）。 */
    static final class TaskEvent {

        private Callable<?> op;
        private Promise<?> promise;

        void set(Callable<?> op, Promise<?> promise) {
            this.op = op;
            this.promise = promise;
        }

        /** 执行任务并把结果/异常收敛到 Future（在写线程调用）。 */
        void execute() {
            try {
                if (op != null) {
                    ((Promise<Object>) promise).complete(((Callable<Object>) op).call());
                }
            } catch (Throwable t) {
                promise.fail(t);
            } finally {
                op = null;
                promise = null;
            }
        }
    }

    /** 环满背压异常（fail-fast 信号，区别于真实 IO 失败：磁盘可能完全正常，仅瞬时不收）。 */
    public static final class WalWriteBusyException extends IOException {
        public WalWriteBusyException(String message) {
            super(message);
        }
    }

    /**
     * @param name     写线程名（仅用于日志/线程标识）
     * @param capacity 环容量，必须为 2 的幂
     */
    public WalWriteDomain(String name, int capacity) {
        if (Integer.bitCount(capacity) != 1) {
            throw new IllegalArgumentException("Disruptor capacity must be power of 2, actual=" + capacity);
        }
        this.name = name;
        this.disruptor = new Disruptor<>(
                TaskEvent::new,
                capacity,
                r -> {
                    Thread t = new Thread(r, name);
                    t.setDaemon(true);
                    return t;
                },
                com.lmax.disruptor.dsl.ProducerType.MULTI,
                new com.lmax.disruptor.TimeoutBlockingWaitStrategy(100, TimeUnit.MILLISECONDS));
        // execute 内部已全量 catch；防御性 handler 保证意外异常不会杀死消费线程
        this.disruptor.setDefaultExceptionHandler(new com.lmax.disruptor.ExceptionHandler<TaskEvent>() {
            @Override
            public void handleEventException(Throwable ex, long sequence, TaskEvent event) {
                log.error("[{}] WAL 写入任务异常, seq={}", name, sequence, ex);
            }

            @Override
            public void handleOnStartException(Throwable ex) {
                log.error("[{}] WAL 写入域启动异常", name, ex);
            }

            @Override
            public void handleOnShutdownException(Throwable ex) {
                log.error("[{}] WAL 写入域停止异常", name, ex);
            }
        });
        this.disruptor.handleEventsWith((EventHandler<TaskEvent>) (event, sequence, endOfBatch) -> event.execute());
    }

    public WalWriteDomain(String name) {
        this(name, DEFAULT_CAPACITY);
    }

    /**
     * 启动消费线程（组件路径由 {@code WalWriteDomainComponent} 调用；自建路径构造后立即调用）。
     *
     * @return this（链式）
     */
    public synchronized WalWriteDomain start() {
        if (ringBuffer != null || closed) {
            return this;
        }
        this.ringBuffer = disruptor.start();
        MetricsManager.gauge(DisruptorMetric.REMAINING_CAPACITY, ringBuffer, RingBuffer::remainingCapacity, METRIC_TAGS);
        log.info("[{}] WAL 写入域启动完成（Disruptor 内核, capacity={}）", name, ringBuffer.getBufferSize());
        return this;
    }

    /**
     * 提交 WAL 写入任务。
     * <p>
     * 环满时<b>立即返回失败 Future</b>（{@link WalWriteBusyException}），不阻塞、不入队；
     * 任务执行异常（含 fsync 失败）经 Future 传播。
     *
     * @param op 写任务（只在写线程执行）
     * @return 持久化完成（含 fsync）后 complete 的 Future
     */
    public <T> Future<T> submit(Callable<T> op) {
        Promise<T> promise = Promise.promise();
        RingBuffer<TaskEvent> rb = ringBuffer;
        if (closed || rb == null) {
            promise.fail(new IOException("WAL write domain not started or closed: " + name));
            MetricsManager.increment(DisruptorMetric.PUBLISH_REJECTED, "disruptor", "wal-write-domain", "reason", "closed");
            return promise.future();
        }
        long seq;
        try {
            // 尝试抛入：一次 CAS，环满立即失败（fail-fast 背压）
            seq = rb.tryNext();
        } catch (InsufficientCapacityException e) {
            promise.fail(new WalWriteBusyException("WAL write ring full (bufferSize=" + rb.getBufferSize() + ")"));
            MetricsManager.increment(DisruptorMetric.PUBLISH_REJECTED, "disruptor", "wal-write-domain", "reason", "busy");
            return promise.future();
        }
        // tryNext 成功后必须 publish，否则消费环永久卡死；set 为纯赋值不抛异常
        rb.get(seq).set(op, promise);
        rb.publish(seq);
        MetricsManager.increment(DisruptorMetric.MESSAGES_PUBLISHED, "disruptor", "wal-write-domain");
        return promise.future();
    }

    @Override
    public void close() {
        if (ringBuffer == null || closed) {
            return;
        }
        closed = true; // 先拒绝新提交，再排空已发布任务
        try {
            disruptor.shutdown(SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            log.warn("[{}] WAL 写线程未在 {}ms 内排空（fsync 疑似卡死），强制 halt；未消费任务的 Future 将保持未完成",
                    name, SHUTDOWN_TIMEOUT_MS);
            disruptor.halt();
        }
    }
}
