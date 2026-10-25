package org.playmore.gateway.net;

import io.micrometer.core.instrument.Counter;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.ServerWebSocket;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.GatewayMetric;

import java.util.ArrayDeque;

/**
 * 出向小包合帧器（每连接一个，网关轻量级）。
 * <p>
 * <b>解决的问题</b>：同一时刻同一玩家的多条独立消息（聊天、rpc 回包）仍会逐条
 * {@code writeBinaryMessage}——每条 = 一次 Netty write + flush 系统调用。3000 CCU 下
 * 网关出向 syscall 数是明确的放大项。
 * <p>
 * <b>方案</b>：同一连接的待发帧在极短窗口（默认 2ms）内追加合并为<b>一个</b> WebSocket
 * 二进制消息（应用层协议为 [totalLen][flag][cmdId][body] 流式帧，多帧拼接天然合法，
 * 入口 {@code GateNetComponent.handleBinaryMessage} 已支持流式多帧解析）：
 * <ul>
 *   <li>首帧到达 → 起 1 个 {@code setTimer(windowMs)} 定时器；后续帧追加 Buffer；</li>
 *   <li>窗口到期 → 一次写出全部积压；</li>
 *   <li>积压字节数达到 {@code max-bytes}（默认 32KB）→ 立即写出（不等窗口）；</li>
 *   <li>关键回包（beginGameRs 登录应答）走 {@link #offerUrgent}：追加即摘取、零窗口等待，
 *       但严格进单写者 FIFO——与普通消息的全局相对顺序、背压复查完全统一（不从其他
 *       线程直写绕过保序纪律）。</li>
 * </ul>
 * 窗口只有 2ms（远小于一帧 50ms），对交互延迟无可感知影响；「不等大批次」由
 * max-bytes 上限 + 关键消息 {@link #offerUrgent} 双保险。
 * <p>
 * <b>线程模型</b>：offer 可能来自多个 gRPC 接收线程（多个 game server 连接分属不同
 * event-loop），timer 回调在 Vert.x 计时线程上触发 flush——两者可能并发摘取批次。
 * 全部共享状态操作 synchronized，临界区为纯内存操作（追加 / 摘取入队，纳秒级）；
 * <b>写出（writeBinaryMessage 的帧封装与缓冲拷贝为微秒级）一律在锁外</b>由单写者
 * 串行执行：批次的「摘取 + 入 FIFO」在<b>同一临界区</b>内原子完成（保证队列顺序恒等于
 * 摘取顺序），无写者时由摘取线程成为写者立即写出，否则仅入队、由在途写者接力消费
 * ——写出顺序恒等于摘取顺序（多线程并发亦不乱序）。
 * 写出前复查 {@code writeQueueFull}（offer 前检查通过后，窗口期内队列仍可能转满，
 * 慢客户端保护与 {@code writeMsg} 策略对齐：满则丢弃批次）。写队列批次数上限
 * {@code max-backlog}（默认 64）：写者线程被长时间调度不到时防无界增长，溢出丢弃
 * 最新批次（写者滞留已是异常态，背压/踢出机制即将接管该连接）。关闭后 pending 与
 * 未写批次直接丢弃（连接已断，客户端会重连全量重同步）。
 * <p>
 * <b>默认开启</b>（{@code gateway.outbound.coalesce.enabled=true}）：h5-client 已支持
 * 按流式解析一个 WS 二进制消息内的多帧拼接（{@code packet.ts decodePackets}）。
 * 不支持流式帧解析的旧客户端可通过配置置 false 回退为逐条直写。
 * <p>
 * <b>配置</b>：
 * <pre>
 * gateway.outbound.coalesce {
 *   enabled     = true     # 旧客户端不支持流式帧解析时置 false 回退
 *   window-ms   = 2        # 合帧窗口（2-5ms 推荐）
 *   max-bytes   = 32768    # 积压上限（16-32KB 推荐），达到即刷
 *   max-backlog = 64       # 写队列批次数上限（写者滞留保护），溢出丢最新批
 * }
 * </pre>
 *
 * @author playmore
 */
public final class OutboundCoalescer {

    private static final Logger log = LogManager.getLogger(OutboundCoalescer.class);

    /** 默认写队列批次数上限（写者滞留时的内存有界保护，配置 max-backlog 可调）。 */
    private static final int DEFAULT_MAX_BACKLOG = 64;

    /**
     * 批次写出结果计数器（<b>静态预取</b>）：每批写出都要记一次，属最热路径。
     * <p>
     * 若现调 {@code MetricsManager.increment(name, tags...)}，每次都会走
     * {@code buildCacheKey}（StringBuilder 拼接 name + 各 tag）+ ConcurrentHashMap 查找
     * ——正是合帧器要省的那类开销。预取后仅剩 {@code Counter.increment()}（纳秒级
     * AtomicLong/LongAdder），亦可安全在锁内调用。
     */
    private static final Counter WRITTEN = counterOf("written");
    private static final Counter DROPPED = counterOf("dropped");
    private static final Counter ERRORS = counterOf("error");
    private static final Counter OVERFLOW_DROPS = counterOf("overflow");

    /** 合并消息数计数器（收益指标：平均合并帧数 = rate(merged)/rate(flush)）。 */
    private static final Counter MERGED_MSGS =
            MetricsManager.cachedCounter(GatewayMetric.COALESCE_MERGED_MSGS);

    private static Counter counterOf(String outcome) {
        return MetricsManager.cachedCounter(GatewayMetric.COALESCE_FLUSH, "outcome", outcome);
    }

    private final ServerWebSocket ws;
    private final Vertx vertx;
    private final long windowMs;
    private final int maxBytes;
    private final int maxBacklog;
    /**
     * 背压丢弃回调（批次因 writeQueueFull 丢弃时在锁外调用，可 null = 无监听）。
     * <p>由 {@code VertxWebSocketServerComponent} 注入：把合帧侧的丢弃纳入连接级慢客户端
     * 记账（recordWriteQueueFull + 达阈值踢出），使慢客户端判定不因合帧吞批而漏账。</p>
     */
    private final Runnable onBackpressure;
    /**
     * 写出成功回调（批次真正写入出站队列后在锁外调用，可 null = 无监听）。
     * <p>
     * <b>为何必须由本类回调、而非调用方在 offer 前清除</b>：合帧模式下 offer 时的
     * {@code writeQueueFull()} 只是「入队瞬间」的快照，真正写出推迟到窗口到期（~2ms 后）。
     * 若调用方在 offer 通过检查时就 {@code clearWriteQueueFull}，背压计时会被反复清零
     * ——慢客户端的 3s 累积永远达不到阈值，踢出机制彻底失效（出站缓冲持续膨胀至 OOM）。
     * 故背压状态的<b>权威判定点</b>必须是真正写出的时刻：写成功才算恢复。
     * </p>
     */
    private final Runnable onWritable;

    /** 积压缓冲（null = 无积压）。 */
    private Buffer pending;
    /** 积压字节数。 */
    private int pendingBytes;
    /** 窗口定时器 ID（null = 未起）。 */
    private Long timerId;
    /** 已关闭（连接断开，丢弃后续 offer）。 */
    private boolean closed;
    /** 合帧统计：最近一个窗口内合并的消息数（摘取时快照上报指标；下批首帧重置）。 */
    private long mergedMsgs;

    /**
     * 已摘取待写批次 FIFO。非空当且仅当 {@link #writerActive}（有写者在锁外写出中，
     * 后续摘取的批次在此排队等待接力写出）。
     */
    private final ArrayDeque<Buffer> writeBacklog = new ArrayDeque<>();
    /** 写者活跃标记：同一时刻至多一个线程在锁外执行 writeBinaryMessage（保序）。 */
    private boolean writerActive;

    OutboundCoalescer(ServerWebSocket ws, Vertx vertx, long windowMs, int maxBytes) {
        this(ws, vertx, windowMs, maxBytes, DEFAULT_MAX_BACKLOG, null, null);
    }

    /**
     * 完整构造（显式注入全部参数）：服务测试与基准等需要精确控制窗口/上限/回调的场景；
     * 生产路径一律走 {@link #createIfEnabled}（配置驱动）。
     */
    public OutboundCoalescer(ServerWebSocket ws, Vertx vertx, long windowMs, int maxBytes,
                             int maxBacklog, Runnable onBackpressure, Runnable onWritable) {
        this.ws = ws;
        this.vertx = vertx;
        this.windowMs = windowMs;
        this.maxBytes = maxBytes;
        this.maxBacklog = Math.max(1, maxBacklog);
        this.onBackpressure = onBackpressure;
        this.onWritable = onWritable;
    }

    /**
     * 按配置创建（{@code gateway.outbound.coalesce.*}）；未启用返回 null（调用方直写，零开销）。
     *
     * @param onBackpressure 批次因出站队列满被丢弃时的回调（慢客户端记账/踢出判定），可 null
     * @param onWritable     批次真正写出成功后的回调（背压状态恢复的权威判定点），可 null
     */
    public static OutboundCoalescer createIfEnabled(ServerWebSocket ws, Vertx vertx,
                                                    Runnable onBackpressure, Runnable onWritable) {
        if (!AppConfig.getBoolean("gateway.outbound.coalesce.enabled", true)) {
            return null;
        }
        long windowMs = Math.max(1L, AppConfig.getLong("gateway.outbound.coalesce.window-ms", 2L));
        int maxBytes = Math.max(1024, AppConfig.getInt("gateway.outbound.coalesce.max-bytes", 32 * 1024));
        int maxBacklog = Math.max(1, AppConfig.getInt("gateway.outbound.coalesce.max-backlog", DEFAULT_MAX_BACKLOG));
        return new OutboundCoalescer(ws, vertx, windowMs, maxBytes, maxBacklog, onBackpressure, onWritable);
    }

    /**
     * 提交一帧待发数据（合并为单帧写出或达量立即写出）。
     *
     * @param frame 已完成协议编码的单帧数据
     */
    public void offer(Buffer frame) {
        Buffer firstBatch = null;
        long merged = 0;
        synchronized (this) {
            if (closed || frame == null || frame.length() == 0) {
                return;
            }
            appendLocked(frame, true);
            if (pendingBytes >= maxBytes) {
                merged = mergedMsgs;
                firstBatch = takeAndEnqueueLocked();
            }
        }
        reportMerged(merged);
        if (firstBatch != null) {
            drainWrites(firstBatch);
        }
    }

    /**
     * 提交一帧<b>关键消息</b>（登录应答等）：追加进当前积压（若有）后立即摘取写出——
     * 零窗口等待，但严格走单写者 FIFO。
     * <p>
     * 相比调用方直接 {@code ws.writeBinaryMessage} 的收益：① 与已在积压中的普通消息
     * 保持全局相对顺序（先积压的帧协议序在前，urgent 追加在尾部不插队）；② 背压复查
     * （writeQueueFull）统一在写出侧执行；③ 不从其他线程绕过单写者纪律制造并发写。
     *
     * @param frame 已完成协议编码的单帧数据
     */
    public void offerUrgent(Buffer frame) {
        Buffer firstBatch;
        long merged;
        synchronized (this) {
            if (closed || frame == null || frame.length() == 0) {
                return;
            }
            // 不起 timer：本方法自身就是「立即摘取」的触发器
            appendLocked(frame, false);
            merged = mergedMsgs;
            firstBatch = takeAndEnqueueLocked();
        }
        reportMerged(merged);
        if (firstBatch != null) {
            drainWrites(firstBatch);
        }
    }

    /**
     * 帧追加进积压（<b>锁内调用</b>）：无积压则新建（startTimer 决定是否起窗口定时器）。
     */
    private void appendLocked(Buffer frame, boolean startTimer) {
        if (pending == null) {
            pending = Buffer.buffer(frame.length()).appendBuffer(frame);
            pendingBytes = frame.length();
            mergedMsgs = 1;
            if (startTimer) {
                timerId = vertx.setTimer(windowMs, id -> flush());
            }
        } else {
            pending.appendBuffer(frame);
            pendingBytes += frame.length();
            mergedMsgs++;
        }
    }

    /**
     * 立即写出全部积压（窗口到期 / 达量 / 外部触发）。
     */
    public void flush() {
        Buffer firstBatch;
        long merged;
        synchronized (this) {
            if (closed || pending == null) {
                return;
            }
            merged = mergedMsgs;
            firstBatch = takeAndEnqueueLocked();
        }
        reportMerged(merged);
        if (firstBatch != null) {
            drainWrites(firstBatch);
        }
    }

    /**
     * 关闭（连接断开）：取消定时器并丢弃积压与未写批次。
     * <p>调用方在 handleDisconnect 清理路径中调用，幂等。在途写出由
     * {@code writeOnce} 的异常吞没兜底（写已断连接只会失败，无副作用）。</p>
     */
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (timerId != null) {
            try {
                vertx.cancelTimer(timerId);
            } catch (Throwable ignored) {
            }
            timerId = null;
        }
        pending = null;
        pendingBytes = 0;
        writeBacklog.clear();
    }

    /** 当前积压字节数（观测/测试用）。 */
    public synchronized int pendingBytes() {
        return pendingBytes;
    }

    /** 最近一个窗口内合并的消息数（观测/测试用）。 */
    public synchronized long mergedMsgs() {
        return mergedMsgs;
    }

    // ==================== 锁内摘取 + 入队（保序核心） ====================

    /**
     * 摘走积压批次并入写队列（<b>锁内调用</b>）：取消窗口定时器、清空积压状态、
     * 批次入 FIFO，并判定本线程是否成为写者。
     * <p>
     * <b>保序不变式</b>：「摘取」与「入队」必须在<b>同一临界区</b>内完成——若分成两次
     * 加锁（摘取后出锁再入队），线程 A 摘走 batch1 后被抢占期间，线程 B 可能摘走并入队
     * 更晚的 batch2，导致队列顺序 ≠ 摘取顺序，写出即乱序。合并进同一临界区后，
     * 队列顺序由构造保证恒等于摘取顺序。
     * <p>
     * <b>溢出保护</b>：写队列已满（max-backlog，写者滞留的异常态）时丢弃本批——
     * 不变量「backlog 非空 ⇒ 写者在途」保证溢出时返回 null 与「有写者」分支一致。
     * mergedMsgs 不在此清零（「最近一批合并数」语义供观测/测试，下批首帧重置）。
     *
     * @return 非 null = 本线程成为写者，需在锁外 {@link #drainWrites} 写出该首批；
     *         null = 已有写者在途（或溢出丢弃），无需本线程写出
     */
    private Buffer takeAndEnqueueLocked() {
        if (timerId != null) {
            try {
                vertx.cancelTimer(timerId);
            } catch (Throwable ignored) {
                // 定时器可能已触发或已取消，取消失败不影响写出
            }
            timerId = null;
        }
        Buffer batch = pending;
        pending = null;
        pendingBytes = 0;
        if (writeBacklog.size() >= maxBacklog) {
            // 写者滞留、写队列溢出：丢弃最新批次（背压/慢客户端踢出机制即将接管该连接）
            OVERFLOW_DROPS.increment();
            log.warn("合帧写队列溢出（写者滞留 {} 批），丢弃批次: bytes={}",
                    writeBacklog.size(), batch.length());
            return null;
        }
        writeBacklog.addLast(batch);
        if (writerActive) {
            return null;
        }
        writerActive = true;
        return writeBacklog.pollFirst();
    }

    // ==================== 锁外写出（单写者保序） ====================

    /**
     * 写者循环（<b>锁外</b>）：写出一批 → 锁内取下一批；队列空时释放写者身份退出。
     * <p>
     * 同一时刻至多一个写者按 FIFO 顺序调用 writeBinaryMessage——Vert.x / Netty 从多线程
     * 并发写同一 WebSocket 不保证消息序，必须在此自行串行化（offer 来自多个 gRPC
     * event-loop 线程，flush 来自 Vert.x 计时线程）。
     */
    private void drainWrites(Buffer first) {
        Buffer batch = first;
        while (true) {
            writeOnce(batch);
            synchronized (this) {
                batch = writeBacklog.pollFirst();
                if (batch == null) {
                    writerActive = false;
                    return;
                }
            }
        }
    }

    /**
     * 单批写出（锁外）：先复查出站队列背压再写。
     * <p>
     * <b>背压复查（慢客户端保护）</b>：offer 前的 writeQueueFull 检查通过后，窗口期内
     * 队列仍可能转满（弱网/挂后台客户端）。此时丢弃整个批次——与 {@code writeMsg} 的
     * 慢客户端策略一致（队列满丢消息、持续满由踢出机制兜底），避免积压进一步放大。
     * 丢弃时回调 {@code onBackpressure}（若注入）：把合帧侧的吞批纳入连接级慢客户端
     * 记账，否则纯合帧流量的连接只丢不记，踢出判定会漏账。
     */
    private void writeOnce(Buffer batch) {
        if (ws.writeQueueFull()) {
            DROPPED.increment();
            log.warn("出站队列已满，丢弃合帧批次: bytes={}（慢客户端，写出前复查）", batch.length());
            fire(onBackpressure, "背压");
            return;
        }
        try {
            ws.writeBinaryMessage(batch);
            WRITTEN.increment();
            // 写成功 = 背压状态恢复的权威判定点（见 onWritable 字段注释）
            fire(onWritable, "可写恢复");
        } catch (Throwable t) {
            // 连接已关/写失败：丢弃积压（closeHandler 会走统一清理）
            ERRORS.increment();
            log.debug("合帧写出失败（连接可能已关闭）: {}", t.getMessage());
        }
    }

    /** 触发回调（锁外）：异常吞没，不打断写者循环消费后续批次。 */
    private static void fire(Runnable callback, String what) {
        if (callback == null) {
            return;
        }
        try {
            callback.run();
        } catch (Throwable t) {
            log.debug("{}回调异常: {}", what, t.getMessage());
        }
    }

    /** 上报本批合并消息数（收益指标：平均合并帧数 = rate(merged)/rate(flush)）。 */
    private static void reportMerged(long merged) {
        if (merged > 0) {
            MERGED_MSGS.increment(merged);
        }
    }
}
