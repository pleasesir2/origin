package org.playmore.chat.verticle;

import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.BulkOperation;
import io.vertx.ext.mongo.BulkWriteOptions;
import io.vertx.ext.mongo.MongoClient;
import io.vertx.redis.client.Response;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.Subscribe;
import org.playmore.api.config.AppContext;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.redis.RedisStreamOps;
import org.playmore.api.transport.ServerIdAllocator;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.api.verticle.eventbus.event.impl.ChatEvent;
import org.playmore.chat.channel.ChannelKind;
import org.playmore.chat.channel.ChatCellConfig;
import org.playmore.chat.owner.ChatCellDirectory;
import org.playmore.chat.store.ChatArchiveSwitch;
import org.playmore.common.chat.ChatKeys;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.util.TimerDefine;
import org.playmore.common.transport.util.TracedTimer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 归档 Actor（doc/refactor/44 §7.4 —— chat:{cN}:arch Stream 的唯一消费者，由 ChatDataActor 降级更名而来）。
 * <p>
 * <b>职责收缩</b>：旧「进程内双缓存 + 号段发号 + 环形缓冲」全部退役（§2.4-改动 4），
 * 本 Actor 只做一件事 —— 把归档 Stream 里的消息<b>至少一次</b>地搬进 Mongo：
 * <ol>
 *   <li>主循环（doc/49 D6 per-cell）：逐 cell {@code XREADGROUP} → 微批 →
 *       {@code bulkWrite} 落 {@code chat_msg} → {@code checkpoint}（D7）→
 *       {@code XACK+XDEL 串联}（D4）；空读 cell 自适应退避（poll-max-backoff-ms）；</li>
 *   <li>崩溃接管：{@code XAUTOCLAIM} 接管 idle &gt; 60s 的 pending（C4；接管条数计
 *       {@code ARCHIVE_REDELIVER}，持续非零说明 ACK 链路异常）；</li>
 *   <li>积压观测：per-cell XLEN 上报 {@code chat.archive.lag}（legacy）/{@code chat.archive.lag.max}
 *       （cell 布局，暴露热点 cell）；</li>
 *   <li>消费总开关（D5）：{@code chat.archive.enabled=false} 停止消费（Mongo 故障止血）；
 *       自动降级：PRIVATE 永不丢；公共频道积压 &gt; 阈值时丢弃并计数（lag-degrade，§10.6.7-R8）。</li>
 * </ol>
 * 落库文档（统一集合，ck 区分频道）：{@code {_id: uid, ck, mid, r, rn, c, t, ts, e, expireAt}}，
 * {@code expireAt} = ts + 频道 retainSeconds（TTL 索引自清理）。
 * <p>
 * <b>多实例</b>：消费者组分摊（组名 arch-cg 全实例共用、消费者名 arch-{serverId} 实例唯一）——
 * Redis 保证同一 entry 只投递组内一个消费者（分摊落库，不重复）；实例宕机后其 pending
 * 由其他实例 XAUTOCLAIM 接管（至少一次 + _id=uid 幂等，§7.4-C2/C4）。
 *
 * @author playmore
 */
@Log4j2
public class ChatArchiveActor extends BaseVerticle {

    /** chat_msg 集合名。 */
    private static final String COLLECTION_CHAT_MSG = "chat_msg";

    /** 频道水位 checkpoint 集合（doc/49 D7）。 */
    private static final String COLLECTION_CHANNEL_META = "chat_channel_meta";

    /** 消费者名（P0：实例唯一，多实例时消费者组内区分） */
    private final String consumerName = "arch-" + ServerIdAllocator.serverId();

    private RedisStreamOps streamOps;
    private MongoClient mongo;
    private ChatCellDirectory directory;

    private String group;
    private int batchSize;
    private boolean lagDegrade;
    private long flushTimerId = -1L;
    private long reclaimTimerId = -1L;
    private long gaugeTimerId = -1L;
    /** 积压 gauge 持有引用（每次 XLEN 后 set，Micrometer 拉取式读取） */
    private final AtomicLong lagGauge = new AtomicLong(0);
    /** per-cell 最大积压 gauge（D6：暴露热点 cell） */
    private final AtomicLong lagMaxGauge = new AtomicLong(0);

    // ======================== per-cell 轮询状态（D6）========================

    /** cell 总数（1 = legacy 单队列） */
    private int cellCount = 1;
    /** per-cell 归档 Stream key（legacy = 单元素数组） */
    private String[] archiveStreams;
    /** per-cell 下次轮询时间戳（自适应退避：空读翻倍，有数据重置） */
    private final Map<Integer, Long> nextPollAt = new HashMap<>();
    /** per-cell 当前退避毫秒 */
    private final Map<Integer, Long> backoffMs = new HashMap<>();
    /**
     * per-cell 在途门闩（评审#8）：xreadgroup 发出到本批落库完成期间禁止同 cell 再发，
     * 防 Redis 慢于轮询周期时的并发读取/落库放大。CAS false→true 准入，drainEntry 完成回调复位。
     */
    private AtomicBoolean[] inFlight;
    /**
     * XACK 成功但 XDEL 失败的待删 entry 集合（评审#5）：已 ACK 的 entry 不再处于 pending，
     * XREADGROUP {@code >} 与 XAUTOCLAIM 都取不到——必须本地登记周期重删，否则永久滞留 Stream。
     * 重启丢失的残留 entry 已落库（不影响正确性，仅占用 Stream 内存）。
     */
    private final Map<String, Set<String>> pendingXdel = new ConcurrentHashMap<>();

    /** pendingXdel 重删的 per-stream 单飞门闩（二轮 P2：防 100ms 周期下重复发起） */
    private final Map<String, AtomicBoolean> pendingXdelInflight = new ConcurrentHashMap<>();

    /** pendingXdel 单轮批量上限（二轮 P2：积压大时多轮匀速清理，单命令体积有界） */
    private static final int PENDING_XDEL_BATCH = 500;

    @Override
    public void start() throws Exception {
        super.start();

        streamOps = AppContext.getBean(RedisStreamOps.class);
        mongo = AppContext.getBean(MongoManagerComponent.class).getDefaultClient();
        directory = AppContext.getBean(ChatCellDirectory.class);

        group = AppConfig.getString("chat.archive.group", "arch-cg");
        batchSize = AppConfig.getInt("chat.archive.batch-size", 200);
        lagDegrade = AppConfig.getBoolean("chat.archive.lag-degrade", true);

        // D6：cell 布局 per-cell 队列（legacy 单队列）
        boolean cellEnabled = ChatCellConfig.enabled();
        cellCount = cellEnabled ? ChatCellConfig.cells() : 1;
        archiveStreams = new String[cellCount];
        inFlight = new AtomicBoolean[cellCount];
        for (int i = 0; i < cellCount; i++) {
            archiveStreams[i] = ChatKeys.archiveStreamCell(i, cellEnabled);
            inFlight[i] = new AtomicBoolean(false);
            // 消费者组创建（幂等 BUSYGROUP）
            PmFuture.await(streamOps.xgroupCreate(archiveStreams[i], group));
            nextPollAt.put(i, 0L);
            backoffMs.put(i, AppConfig.getLong("chat.archive.poll-interval-ms", 100L));
        }

        // 首轮立即消费一次（缩短启动空窗）
        consume();
        long pollMs = AppConfig.getLong("chat.archive.poll-interval-ms", 5000L);
        flushTimerId = TracedTimer.setPeriodic(pollMs, TimerDefine.ChatArchiveConsume, null,
                _ -> consume());
        // 崩溃接管：每 30s 扫一次 pending（idle > 60s 视为实例死亡，C4）
        reclaimTimerId = TracedTimer.setPeriodic(30_000L, TimerDefine.ChatArchiveConsume, null,
                id -> reclaim());
        // 积压观测：每 15s 上报 gauge（§10.6.6）
        MetricsManager.gauge(ChatMetric.ARCHIVE_LAG, lagGauge, AtomicLong::get);
        MetricsManager.gauge(ChatMetric.ARCHIVE_LAG_MAX, lagMaxGauge, AtomicLong::get);
        gaugeTimerId = TracedTimer.setPeriodic(15_000L, TimerDefine.ChatArchiveConsume, null,
                id -> reportLag());

        log.info("[start] ==================== ChatArchiveActor 启动完成, group={}, consumer={}, batch={}, cells={} ====================",
                group, consumerName, batchSize, cellCount);
    }

    @Override
    public void stop() {
        if (flushTimerId != -1L) {
            TracedTimer.cancel(flushTimerId);
        }
        if (reclaimTimerId != -1L) {
            TracedTimer.cancel(reclaimTimerId);
        }
        if (gaugeTimerId != -1L) {
            TracedTimer.cancel(gaugeTimerId);
        }
        log.info("[stop] ==================== ChatArchiveActor 停止完成 ====================");
    }

    // ======================== @Subscribe 对外 API（ChatEvent 域） ========================

    /**
     * 归档积压观测（GM / 巡检；doc/49 D6：返回 per-cell 明细 + 最大值）。
     *
     * @param empty 占位 payload
     * @return JsonObject（lag / lagMax / cells / enabled / group / consumer）
     */
    @Subscribe(chatEvent = ChatEvent.ARCHIVE_STATUS)
    public JsonObject handleArchiveStatus(String empty) {
        long total = 0;
        long max = 0;
        JsonObject perCell = new JsonObject();
        for (int i = 0; i < cellCount; i++) {
            Long lag = PmFuture.await(streamOps.xlen(archiveStreams[i])
                    .map(r -> r == null ? 0L : r.toLong()));
            total += lag;
            max = Math.max(max, lag);
            perCell.put("c" + i, lag);
        }
        return new JsonObject()
                .put("lag", total)
                .put("lagMax", max)
                .put("cells", cellCount)
                .put("perCell", perCell)
                .put("enabled", ChatArchiveSwitch.consumeEnabled())
                .put("group", group)
                .put("consumer", consumerName);
    }

    /**
     * 优雅停服排空（ChatDataComponent.stop 经 EventBus 调入，Actor 虚拟线程）：
     * 逐 cell 同步循环 XREADGROUP → 落库 → XACK/XDEL，直到全部队列清空（上限轮次防失控）。
     * 停服期间无新投递（上游已停），排空即完整；若排空中 Redis/Mongo 异常，
     * 残留 entry 由重启后 XAUTOCLAIM 接管（至少一次，不丢）。
     */
    @Subscribe(chatEvent = ChatEvent.ARCHIVE_DRAIN)
    public JsonObject handleDrain(String empty) {
        if (!ChatArchiveSwitch.consumeEnabled()) {
            return new JsonObject().put("drained", 0).put("reason", "disabled");
        }
        final int maxRounds = 50;   // 50 × batch(200) × cells 上限保护
        int total = 0;
        try {
            for (int c = 0; c < cellCount; c++) {
                for (int round = 0; round < maxRounds; round++) {
                    Response resp = PmFuture.await(
                            streamOps.xreadgroup(archiveStreams[c], group, consumerName, batchSize));
                    if (isEmptyResponse(resp)) {
                        break;   // 该 cell 已清空
                    }
                    Integer count = PmFuture.await(drainEntries(archiveStreams[c], resp.get(0).get(1)));
                    if (count == null || count == 0) {
                        break;
                    }
                    total += count;
                }
            }
        } catch (Exception e) {
            log.warn("[drain] 排空中断（已排 {} 条，残留由重启 XAUTOCLAIM 接管）: {}", total, e.getMessage());
        }
        log.info("[drain] 优雅停服排空完成: {} 条", total);
        return new JsonObject().put("drained", total);
    }

    // ======================== 主循环（per-cell + 自适应退避，D6）========================

    /**
     * 消费一轮：遍历全部 cell，只轮询「退避到期」的 cell。
     * 空读 ⇒ 退避翻倍（上限 poll-max-backoff-ms）；有数据 ⇒ 重置为初始间隔。
     * <p>
     * 评审#8：per-cell in-flight CAS 门闩——上一轮读取/落库未完成的 cell 本轮跳过，
     * 防 Redis 慢于轮询周期（100ms）时同 cell 并发读取放大 Mongo 压力。
     */
    private void consume() {
        if (!ChatArchiveSwitch.consumeEnabled()) {
            return;   // D5/R8/L5：Mongo 故障时临时关（只保热态 Stream）
        }
        flushPendingXdel();   // 评审#5：顺带重删「已 ACK 未删」的滞留 entry
        long now = System.currentTimeMillis();
        for (int i = 0; i < cellCount; i++) {
            if (directory != null && directory.enforce() && !directory.owns(i)) {
                nextPollAt.put(i, now);
                continue;
            }
            if (now < nextPollAt.getOrDefault(i, 0L)) {
                continue;   // 该 cell 退避中
            }
            final int idx = i;
            if (!inFlight[idx].compareAndSet(false, true)) {
                continue;   // 评审#8：上一轮在途（读或落库未完成），跳过
            }
            streamOps.xreadgroup(archiveStreams[idx], group, consumerName, batchSize)
                    .onSuccess(resp -> handleRead(idx, resp))
                    .onFailure(t -> {
                        inFlight[idx].set(false);   // 读取失败：本轮结束，复位门闩
                        MetricsManager.increment(ChatMetric.REDIS_ERROR, "op", "xreadgroup");
                        log.warn("[consume] 归档读取失败 cell={}: {}", idx, t.getMessage());
                    });
        }
    }

    /** 读后按「是否有数据」调整该 cell 的退避（D6：空读递增，有数据恢复） */
    private void adjustBackoff(int idx, boolean hasData) {
        long base = AppConfig.getLong("chat.archive.poll-interval-ms", 100L);
        long max = AppConfig.getLong("chat.archive.poll-max-backoff-ms", 1000L);
        if (hasData) {
            backoffMs.put(idx, base);
        } else {
            backoffMs.merge(idx, 2L, Math::multiplyExact);
            if (backoffMs.get(idx) > max) {
                backoffMs.put(idx, max);
            }
        }
        nextPollAt.put(idx, System.currentTimeMillis() + backoffMs.get(idx));
    }

    /** 崩溃接管（XAUTOCLAIM idle > 60s，C4；逐 cell；同样走 in-flight 门闩——评审#8） */
    private void reclaim() {
        for (int i = 0; i < cellCount; i++) {
            if (directory != null && directory.enforce() && !directory.owns(i)) {
                continue;
            }
            final int idx = i;
            if (!inFlight[idx].compareAndSet(false, true)) {
                continue;   // 在途（consume 或上轮 reclaim），跳过
            }
            streamOps.xautoclaim(archiveStreams[idx], group, consumerName, 60_000L, batchSize)
                    .onSuccess(resp -> {
                        // XAUTOCLAIM 返回 [cursor, entries, deletedIds?]；entries 在 index 1
                        if (resp != null && resp.size() >= 2 && resp.get(1) != null
                                && resp.get(1).size() > 0) {
                            int claimed = resp.get(1).size();
                            MetricsManager.increment(ChatMetric.ARCHIVE_REDELIVER, claimed);
                            handleClaimed(idx, resp.get(1));   // 门闩由 handleClaimed 复位
                        } else {
                            inFlight[idx].set(false);
                        }
                    })
                    .onFailure(t -> {
                        inFlight[idx].set(false);
                        log.debug("[reclaim] XAUTOCLAIM 失败 cell={}: {}", idx, t.getMessage());
                    });
        }
    }

    /** 解析 XREADGROUP 完整响应并落库（门闩在 drainEntries 完成回调复位——评审#8） */
    private void handleRead(int idx, Response resp) {
        boolean empty = isEmptyResponse(resp);
        adjustBackoff(idx, !empty);
        if (empty) {
            inFlight[idx].set(false);   // 空读：本轮结束
            return;
        }
        // 主循环 fire-and-forget：失败不 ACK 等重投（至少一次），积压保护在 drainEntries 失败分支
        drainEntries(archiveStreams[idx], resp.get(0).get(1))
                .onSuccess(count -> inFlight[idx].set(false))   // 落库完成：复位门闩（评审#8）
                .onFailure(t -> {
                    inFlight[idx].set(false);       // 落库失败：复位门闩（下轮重投）
                    log.error("[handleRead] cell={} 归档落库失败（将重投）: {}", idx, t.getMessage());
                });
    }

    /**
     * XAUTOCLAIM 接管落库（评审#8 补丁）：入参直接是 entries 数组 [ [id, fields], ... ]，
     * 与 XREADGROUP 的 resp.get(0).get(1) 同构。此前误传给期望完整响应结构的旧 drainEntry，
     * 解析必抛 UnsupportedOperationException → inFlight 门闩永久锁死 →
     * 该 cell 归档停摆、pending 永无接管（mid 断流的根因）。
     */
    private void handleClaimed(int idx, Response entries) {
        drainEntries(archiveStreams[idx], entries)
                .onSuccess(count -> {
                    inFlight[idx].set(false);       // 落库完成：复位门闩（评审#8）
                    if (count > 0) {
                        log.info("[handleClaimed] cell={} 接管并归档 {} 条 pending", idx, count);
                    }
                })
                .onFailure(t -> {
                    inFlight[idx].set(false);       // 落库失败：复位门闩（下轮接管重试）
                    log.error("[handleClaimed] cell={} 接管落库失败（保留 pending 待下轮接管）: {}", idx, t.getMessage());
                });
    }

    /** XREADGROUP / XAUTOCLAIM 空响应判定（无新消息 / 响应结构缺失） */
    private boolean isEmptyResponse(Response resp) {
        if (resp == null || resp.size() == 0) {
            return true;
        }
        // resp = [ [streamKey, [entry, entry...]] ]（单 stream 读取）
        Response first = resp.get(0);
        if (first == null || first.size() < 2) {
            return true;
        }
        Response entries = first.get(1);
        return entries == null || entries.size() == 0;
    }

    // ======================== 落库 / ACK / checkpoint ========================

    /**
     * ACK + DEL 串联（docs/refactor/49 D4 + 评审#5：两段失败语义分别处理）。
     * <p>
     * <b>为什么必须 compose</b>：map 会把 Future&lt;Response&gt; 当普通值包进外层 ⇒ XDEL 变 fire-and-forget。
     * 而 lag 基于 XLEN（与 ACK 状态无关）⇒ XDEL 不生效则 lag 永不下降，长期卡在「积压超限」。
     * <p>
     * <b>失败语义（评审#5 拆分）</b>：
     * <ul>
     *   <li><b>XACK 失败</b>：entry 仍在 pending，XAUTOCLAIM / {@code >} 重投兜底
     *       （落库幂等由 _id=uid upsert 吸收）——正确语义，如实计数日志；</li>
     *   <li><b>XACK 成功但 XDEL 失败</b>：entry 已确认、不再 pending，<b>重投机制覆盖不到</b>
     *       ——登记 {@link #pendingXdel} 由 {@link #flushPendingXdel()} 周期重删，
     *       否则永久滞留 Stream（lag 永不下降）。</li>
     * </ul>
     */
    private Future<Void> ackAndDelete(String stream, List<String> entryIds) {
        if (entryIds.isEmpty()) {
            return Future.succeededFuture();
        }
        String[] ids = entryIds.toArray(String[]::new);
        return streamOps.xack(stream, group, entryIds)
                .compose(v -> xdelWithFallback(stream, ids, entryIds))
                .recover(t -> {
                    // 只可能是 XACK 失败（XDEL 失败已在 xdelWithFallback 内部兜住）
                    MetricsManager.increment(ChatMetric.ARCHIVE_ACK_FAILED, "op", "xack");
                    log.error("[archive] XACK 失败（entry 保留 pending 将重投，幂等由 _id=uid 保证）stream={}, n={}",
                            stream, entryIds.size(), t);
                    return Future.succeededFuture();
                });
    }

    /** XDEL + 失败登记 pendingXdel（评审#5：已 ACK 的 entry 重投覆盖不到，必须周期重删） */
    private Future<Void> xdelWithFallback(String stream, String[] ids, List<String> entryIds) {
        return streamOps.xdel(stream, ids)
                .<Void>mapEmpty()
                .recover(t -> {
                    MetricsManager.increment(ChatMetric.ARCHIVE_ACK_FAILED, "op", "xdel");
                    log.error("[archive] XDEL 失败（已 ACK 不再重投，登记 pendingXdel 周期重删）stream={}, n={}",
                            stream, entryIds.size(), t);
                    pendingXdel.computeIfAbsent(stream, k -> ConcurrentHashMap.newKeySet()).addAll(entryIds);
                    return Future.succeededFuture();
                });
    }

    /**
     * pendingXdel 周期重删（每轮 consume 前顺带，评审#5 + 二轮 P2 工程化）。
     * <p>
     * 工程化约束：
     * <ul>
     *   <li><b>单飞</b>：per-stream in-flight 门闩——上一轮重删未返回不重复发起
     *       （100ms 周期 + 慢 Redis 下防 XDEL 风暴）；</li>
     *   <li><b>批量上限</b>：每轮每 stream 最多删 {@value #PENDING_XDEL_BATCH} 条
     *       （积压大时多轮匀速清理，单命令体积有界）；</li>
     *   <li><b>重启丢失</b>：残留 entry 已落库（不影响正确性，仅占用 Stream 内存；
     *       容量由 degradeIfFlood 降级兜底）。</li>
     * </ul>
     */
    private void flushPendingXdel() {
        pendingXdel.forEach((stream, ids) -> {
            if (ids.isEmpty()
                    || !pendingXdelInflight.computeIfAbsent(stream, k -> new AtomicBoolean(false))
                    .compareAndSet(false, true)) {
                return;   // 空集合或上轮在途：跳过
            }
            List<String> batch = new ArrayList<>(Math.min(ids.size(), PENDING_XDEL_BATCH));
            int i = 0;
            for (String id : ids) {
                batch.add(id);
                if (++i >= PENDING_XDEL_BATCH) {
                    break;
                }
            }
            streamOps.xdel(stream, batch.toArray(String[]::new))
                    .onSuccess(v -> {
                        ids.removeAll(batch);
                        pendingXdelInflight.get(stream).set(false);
                    })
                    .onFailure(t -> {
                        pendingXdelInflight.get(stream).set(false);
                        log.warn("[pendingXdel] 重删失败 stream={}, n={}: {}",
                                stream, batch.size(), t.getMessage());
                    });
        });
    }

    /**
     * 有效 entry（评审#2：entryId 与文档绑对——杜绝「entryIds 含脏、ops 只有效」的索引错位，
     * degradeIfFlood 遍历本结构时 entryId/doc 天然对齐，不可能 ACK/XDEL 错误 Entry）。
     */
    private record ValidEntry(String entryId, JsonObject doc) {
    }

    /**
     * 单批落库（解析 → bulkWrite → checkpoint → XACK+XDEL；返回本批处理条数）——
     * 主循环（异步）与停服排空（同步 await）共用。
     * 入参为 entries 数组（[ [id, fields], ... ]）：XREADGROUP 取 resp.get(0).get(1)，
     * XAUTOCLAIM 取 resp.get(1)，两者 entry 结构同构。
     * 失败语义：不 ACK 等重投（至少一次）；公共频道积压超限时降级丢弃（PRIVATE 永不丢，R8）。
     * <p>
     * 门闩安全：本方法在 inFlight 门闩 CAS 之后被<b>同步</b>调用（handleRead/handleClaimed），
     * 解析段若直接抛异常，onSuccess/onFailure 复位回调链尚未建立 → 门闩永久锁死
     * （该 cell 归档停摆、pending 永无接管）。故解析同步异常一律转 failedFuture 走 onFailure 复位。
     */
    private Future<Integer> drainEntries(String stream, Response entries) {
        try {
            return drainEntries0(stream, entries);
        } catch (RuntimeException e) {
            log.error("[archive] 批次解析同步异常（转失败流，entry 保留 pending 待重投）stream={}", stream, e);
            return Future.failedFuture(e);
        }
    }

    private Future<Integer> drainEntries0(String stream, Response entries) {
        List<ValidEntry> valid = new ArrayList<>(entries.size());
        List<String> dirtyIds = new ArrayList<>();
        for (int i = 0; i < entries.size(); i++) {
            Response entry = entries.get(i);
            if (entry.size() < 2) {
                // 结构残缺 Entry（评审 P2-poison：不得永久 pending 反复重投）——
                // 尽力取 id 进 dirtyIds 清理；size()==0 无法定位，只能跳过
                if (entry.size() > 0 && entry.get(0) != null) {
                    dirtyIds.add(entry.get(0).toString());
                }
                continue;
            }
            String entryId = entry.get(0).toString();
            JsonObject doc = toDocument(entry.get(1));
            if (doc == null) {
                dirtyIds.add(entryId);   // 脏数据：直接 ACK 跳过（不进 ops，评审#2 绑对）
                continue;
            }
            valid.add(new ValidEntry(entryId, doc));
        }
        if (valid.isEmpty()) {
            if (!dirtyIds.isEmpty()) {
                // 脏数据：ACK 跳过 + 删除 entry（XACK 只清确认位，entry 本体需 XDEL，否则队列无限累积）
                return ackAndDelete(stream, dirtyIds).map(v -> dirtyIds.size());
            }
            return Future.succeededFuture(0);
        }
        // upsert 而非 insert：至少一次语义下重投必然发生（XACK 失败 / XAUTOCLAIM 接管），
        // 普通 insert 撞 _id=uid 会 duplicate key 整批失败 → pending 永远清不掉。
        // replace + upsert（filter=_id）：不存在则插入，已存在则原位替换（同 uid 同内容，幂等）。
        List<BulkOperation> ops = new ArrayList<>(valid.size());
        List<String> allIds = new ArrayList<>(valid.size() + dirtyIds.size());
        for (ValidEntry ve : valid) {
            ops.add(BulkOperation.createReplace(
                            new JsonObject().put("_id", ve.doc().getValue("_id")), ve.doc())
                    .setUpsert(true));
            allIds.add(ve.entryId());
        }
        allIds.addAll(dirtyIds);   // 脏 entry 一并 ACK+DEL（不丢队列清理）
        // 微批落库（§7.4：bulkWrite 一次往返；至少一次语义由 XACK 在落库成功后触发保证）
        // unordered：单条异常不阻断批次内其余文档（配合 upsert 实现真正的批次级幂等）
        return mongo.bulkWriteWithOptions(
                COLLECTION_CHAT_MSG, ops, new BulkWriteOptions().setOrdered(false))
                .compose(v -> checkpoint(maxMidByCk(ops))             // D7：水位 checkpoint
                        .compose(ignored -> ackAndDelete(stream, allIds))     // D4：ACK+DEL 串联
                        .map(x -> (Integer) ops.size()), t -> {
                            MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "archive_mongo");
                            // 落库失败：不 ACK（等重投）。积压保护：公共频道超限丢弃（PRIVATE 永不丢，R8）
                            if (lagDegrade) {
                                degradeIfFlood(stream, valid);
                            }
                            return Future.failedFuture(t);
                        });
    }

    /** 批内各频道最大 mid 聚合（checkpoint 用） */
    private static Map<String, Long> maxMidByCk(List<BulkOperation> ops) {
        Map<String, Long> out = new HashMap<>();
        for (BulkOperation op : ops) {
            JsonObject doc = op.getDocument();
            String ck = doc.getString("ck", "");
            long mid = doc.getLong("mid", 0L);
            out.merge(ck, mid, Math::max);
        }
        return out;
    }

    /**
     * 按批聚合各频道最大 mid → chat_channel_meta（$max upsert，1 次往返；D7）。
     * <p>
     * 失败仅告警（重建退化为 stream/cold 兜底，非致命）；TTL 比消息保留期多 7 天
     * （水位要比消息活得久，重建才有依据）。
     */
    private Future<Void> checkpoint(Map<String, Long> maxMidByCk) {
        if (maxMidByCk.isEmpty()) {
            return Future.succeededFuture();
        }
        long now = System.currentTimeMillis();
        List<BulkOperation> ops = new ArrayList<>(maxMidByCk.size());
        maxMidByCk.forEach((ck, mid) -> {
            long retain = retainSecondsOf(ck);
            JsonObject update = new JsonObject()
                    .put("$max", new JsonObject().put("mid", mid))
                    // expireAt 用 $date 扩展 JSON；值必须是 ISO-8601 字符串 ——
                    // JsonObjectCodec.writeDateTime 直接 OffsetDateTime.parse，数字会被当日期串解析抛
                    // DateTimeParseException；裸 java.util.Date 则抛 Unknown BsonType（两种写法都炸）
                    .put("$set", new JsonObject().put("u", now)
                            .put("expireAt", new JsonObject().put("$date", java.time.Instant
                                    .ofEpochMilli(now + (retain > 0 ? retain : 3 * 86400L) * 1000L
                                            + 7 * 86400_000L).toString())));
            ops.add(BulkOperation.createUpdate(new JsonObject().put("_id", ck), update).setUpsert(true));
        });
        return mongo.bulkWriteWithOptions(COLLECTION_CHANNEL_META, ops,
                        new BulkWriteOptions().setOrdered(false))
                .<Void>mapEmpty()
                .recover(t -> {
                    // 双计数说明（doc/50 §8.2）：ARCHIVE_CHECKPOINT_FAILED 是本业务专用指标（告警主口径），
                    // MONGO_ERROR{op=archive_checkpoint} 归入 Mongo 后端故障总量；同一失败在
                    // 告警规则中按「去重说明」处理，值班不当作两次失败
                    MetricsManager.increment(ChatMetric.ARCHIVE_CHECKPOINT_FAILED);
                    MetricsManager.increment(ChatMetric.MONGO_ERROR, "op", "archive_checkpoint");
                    log.warn("[archive] checkpoint 失败（重建退化为 stream/cold 兜底）: {}", t.getMessage());
                    return Future.succeededFuture();
                });
    }

    /**
     * 积压自动降级：私聊永不丢，公共频道超阈值丢弃（§10.6.7-R8；per-cell）。
     * <p>
     * 评审#2：入参为 {@link ValidEntry} 绑对结构（entryId 与文档一一对应），
     * 批次中夹有脏 Entry 时也不会 ACK/XDEL 错位（原 entryIds.get(i)↔ops.get(i) 索引错位已消除）。
     */
    private void degradeIfFlood(String stream, List<ValidEntry> valid) {
        streamOps.xlen(stream)
                .onSuccess(lagResp -> {
                    long lag = lagResp == null ? 0 : lagResp.toLong();
                    if (lag > 100_000L) {
                        List<String> dropIds = new ArrayList<>();
                        for (ValidEntry ve : valid) {
                            String ck = ve.doc().getString("ck", "");
                            if (!ck.startsWith("pm:")) {
                                dropIds.add(ve.entryId());
                                MetricsManager.increment(ChatMetric.ARCHIVE_DROPPED, "kind", ck);
                            }
                        }
                        if (!dropIds.isEmpty()) {
                            // ACK + XDEL 缺一不可（D4 compose；lag 基于 XLEN，只 ACK 不 XDEL lag 永不下降）
                            ackAndDelete(stream, dropIds);
                            log.warn("[degradeIfFlood] stream={} 积压 lag={} 超限，丢弃公共频道归档 {} 条（私聊保留）",
                                    stream, lag, dropIds.size());
                        }
                    }
                });
    }

    // ======================== 文档组装 / 工具 ========================

    /**
     * Stream entry fields → Mongo 文档（{_id=uid, ck, mid, r, rn, c, t, ts, e, expireAt}）。
     * <p>
     * 评审 P2-poison：数字字段 parse 异常<b>单条隔离</b>（返回 null 走脏数据 ACK+DEL 路径）——
     * 恶意/损坏 Entry 不得炸出整批导致「不 ACK → 重投 → 再失败」永久阻塞。
     */
    private JsonObject toDocument(Response fields) {
        try {
            return toDocument0(fields);
        } catch (RuntimeException e) {
            MetricsManager.increment(ChatMetric.ARCHIVE_POISON);
            log.warn("[archive] poison entry 隔离为脏数据（ACK+DEL）: {}", e.getMessage());
            return null;
        }
    }

    private JsonObject toDocument0(Response fields) {
        String ck = null, rn = "", c = "", e = "";
        long uid = 0, mid = 0, r = 0, ts = 0;
        int t = 1;
        for (int f = 0; f + 1 < fields.size(); f += 2) {
            String key = fields.get(f).toString();
            String value = fields.get(f + 1) == null ? "" : fields.get(f + 1).toString();
            switch (key) {
                case "ck" -> ck = value;
                case "mid" -> mid = Long.parseLong(value);
                case "u" -> uid = Long.parseLong(value);
                case "r" -> r = Long.parseLong(value);
                case "rn" -> rn = value;
                case "c" -> c = value;
                case "t" -> t = Integer.parseInt(value);
                case "ts" -> ts = Long.parseLong(value);
                case "e" -> e = value;
                default -> { /* 忽略未知字段 */ }
            }
        }
        if (ck == null || uid <= 0) {
            return null;   // 必要字段缺失：脏数据
        }
        long retainSeconds = retainSecondsOf(ck);
        JsonObject doc = new JsonObject()
                .put("_id", uid)
                .put("ck", ck)
                .put("mid", mid)
                .put("r", r)
                .put("rn", rn)
                .put("c", c)
                .put("t", t)
                .put("ts", ts)
                .put("e", e);
        // 评审#6：私聊参与者多键索引字段（pm:{lo}-{hi} 解析）——会话列表 Mongo 重建
        // （ZSET 丢失后 db.chat_msg.find({pr: roleId}) 反查该玩家全部私聊会话，双前缀正则不可行）
        if (ck.startsWith("pm:")) {
            long[] loHi = parsePmPair(ck);
            if (loHi != null) {
                doc.put("pr", new io.vertx.core.json.JsonArray().add(loHi[0]).add(loHi[1]));
            }
        }
        if (retainSeconds > 0) {
            // $date 扩展 JSON，值必须为 ISO-8601 字符串（见 checkpoint 注释）
            doc.put("expireAt", new JsonObject().put("$date",
                    java.time.Instant.ofEpochMilli(ts + retainSeconds * 1000L).toString()));
        } else {
            // 不落库频道（SYSTEM）：给最短 TTL 兜底（写入了就让它尽快过期）
            doc.put("expireAt", new JsonObject().put("$date",
                    java.time.Instant.ofEpochMilli(ts + 3600_000L).toString()));
        }
        return doc;
    }

    /** 解析 pm:{lo}-{hi} → [lo, hi]（非法格式返回 null；包私有 = L1 可测） */
    static long[] parsePmPair(String ck) {
        int dash = ck.indexOf('-', 3);
        if (dash <= 3) {
            return null;
        }
        try {
            long lo = Long.parseLong(ck.substring(3, dash));
            long hi = Long.parseLong(ck.substring(dash + 1));
            return lo > 0 && hi > 0 ? new long[]{lo, hi} : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** 按前缀推断频道保留时长（wd=7天 / al=30天 / pm=30天 / rg=3天） */
    private static long retainSecondsOf(String ck) {
        int colon = ck.indexOf(':');
        ChannelKind kind = colon > 0 ? ChannelKind.fromCode(ck.substring(0, colon)) : null;
        return kind == null ? 3 * 86400L : kind.retainSeconds();
    }

    /** 积压 gauge 上报（§10.6.6；per-cell：总量 + 最大值） */
    private void reportLag() {
        List<Future<Response>> lens = new ArrayList<>(cellCount);
        for (int i = 0; i < cellCount; i++) {
            lens.add(streamOps.xlen(archiveStreams[i]));
        }
        Future.join(lens).onSuccess(joined -> {
            long total = 0;
            long max = 0;
            for (int i = 0; i < cellCount; i++) {
                Response r = joined.resultAt(i);
                long lag = r == null ? 0 : r.toLong();
                total += lag;
                max = Math.max(max, lag);
            }
            lagGauge.set(total);
            lagMaxGauge.set(max);
        });
    }
}
