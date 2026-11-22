package org.playmore.common.wal;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import lombok.Getter;
import lombok.Setter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MapDB WAL 存储 —— 基于 WAL 的 Entity 数据本地备份与恢复。
 * <p>
 * <b>核心职责</b>：
 * <ul>
 *   <li>Entity 持久化到 MongoDB 之前，先写 WAL（Write-Ahead）</li>
 *   <li>MongoDB 写入成功后，写 Checkpoint 标记</li>
 *   <li>启动时检测是否有未 Checkpoint 的 WAL 记录，如有则自动恢复</li>
 * </ul>
 * <p>
 * <b>三层防护体系</b>：
 * <pre>
 *   第一层：WAL 同步写入 + fsync（保证宕机不丢数据）
 *   第二层：Checkpoint 机制（标记已安全持久化到 MongoDB 的位置）
 *   第三层：启动时自动 Replay（从最后一个 Checkpoint 之后恢复）
 * </pre>
 * <p>
 * <b>数据流</b>：
 * <pre>
 *   业务写入 → WAL.write(PUT, entityId, jsonDoc) → MongoDB.upsert(doc)
 *                                                       ↓ 成功
 *                                                  WAL.writeCheckpoint()
 *
 *   启动恢复 → WalReader.readSinceLastCheckpoint() → replay 到 MongoDB
 * </pre>
 * <p>
     * <b>线程模型</b>：WalWriter 内部有 ReentrantLock，写入与恢复都可多线程调用。
 *
 * @author playmore
 */
public final class MapDbWalStore implements AutoCloseable {

    private static final Logger log = LogManager.getLogger(MapDbWalStore.class);

    /** WAL 文件名前缀 */
    private static final String WAL_PREFIX = "entity_wal";

    /** 全局单例 */
    private static volatile MapDbWalStore INSTANCE;

    private final WalWriter writer;
    private final WalReader reader;
    /**
     * -- GETTER --
     *  获取 WAL 目录。
     */
    @Getter
    private final Path walDir;

    /** 是否需要恢复（启动时检测）
     * -- GETTER --
     *  是否需要恢复。
     */
    @Getter
    private volatile boolean needRecover;

    /** 恢复回调（由外部注入）
     * -- SETTER --
     *  设置恢复回调。
     */
    @Setter
    private RecoverCallback recoverCallback;

    /** 最近一次 checkpoint 时间（毫秒；0 = 进程启动后尚未 checkpoint）。 */
    private volatile long lastCheckpointMs;

    /** 构造时间（从未 checkpoint 时作为 WAL 年龄基线）。 */
    private final long constructedMs = System.currentTimeMillis();

    /**
     * WAL 专用单写线程域（Disruptor 内核；fsync 剥离出 EVENT_LOOP 调用链；环满 fail-fast 背压）。
     * 生产路径由 {@code WalWriteDomainComponent} 创建并注入，生命周期归组件；
     * 测试路径自建自启（构造时），随 store 一起关闭。
     */
    private final WalWriteDomain writeDomain;

    /** true = 本 store 自建并拥有 writeDomain（close 时一并关闭）；false = 注入域，由组件关闭。 */
    private final boolean ownedWriteDomain;

    /**
     * 未确认落库的 WAL 批次水位登记（batchSeq → key 集合）。
     * <p>
     * <b>checkpoint 门控</b>：WAL 是全进程共享单例，某个场景/路径的批次 ACK 不代表
     * 其他批次对应的写入均已成功——只有登记表为空（无任何「已写 WAL 未确认落库」的记录）
     * 时才允许推进全局 checkpoint，否则会把其他在途写的数据标成“已安全”，宕机后丢失重放机会。
     * <p>
     * 登记时机 = 写线程任务开始（早于真正写文件）；解除时机 = 调用方
     * {@link #completeBatch(long)} 确认对应数据已成功落库（含级联释放：全量 PUT 语义下，
     * 更晚成功的批次覆盖同 key 的更早失败批次）。
     */
    private final NavigableMap<Long, Set<String>> outstandingBatches = new ConcurrentSkipListMap<>();

    /** 批次水位序号发生器（写线程内单调分配，序 = WAL 文件追加序）。 */
    private final AtomicLong batchSeqGen = new AtomicLong();

    /** 测试/自建路径：内部自建写入域并立即启动（生命周期随 store）。 */
    public MapDbWalStore(Path walDir) {
        this(walDir, new WalWriteDomain("playmore-wal-writer").start(), true);
    }

    /**
     * 生产路径：注入共享写入域（由 {@code WalWriteDomainComponent} 按 components.conf
     * 创建/启动/关闭），本 store 不负责其生命周期。
     */
    public MapDbWalStore(Path walDir, WalWriteDomain writeDomain) {
        this(walDir, java.util.Objects.requireNonNull(writeDomain, "writeDomain"), false);
    }

    private MapDbWalStore(Path walDir, WalWriteDomain writeDomain, boolean ownedWriteDomain) {
        this.walDir = walDir;
        this.writeDomain = writeDomain;
        this.ownedWriteDomain = ownedWriteDomain;
        this.writer = new WalWriter(walDir, WAL_PREFIX);
        this.reader = new WalReader(walDir, WAL_PREFIX);
        this.needRecover = false;
    }

    /**
     * WAL 目录总字节数（所有 entity_wal 前缀文件）。
     * <p>供指标 Gauge 调用（可能来自抓取线程）：只读目录遍历，线程安全；
     * IO 异常时返回 -1（观测降级，不影响主流程）。</p>
     */
    public long walSizeBytes() {
        try (java.util.stream.Stream<Path> files = Files.list(walDir)) {
            return files
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().startsWith(WAL_PREFIX))
                    .mapToLong(p -> {
                        try {
                            return Files.size(p);
                        } catch (IOException e) {
                            return 0L;
                        }
                    })
                    .sum();
        } catch (IOException e) {
            return -1L;
        }
    }

    /**
     * 距最近一次 checkpoint 的毫秒数（从未 checkpoint 时按构造时间起算）。
     * <p>即「最老未确认 WAL 数据的暴露窗口」，进看板告警。</p>
     */
    public long checkpointAgeMs() {
        long base = lastCheckpointMs != 0L ? lastCheckpointMs : constructedMs;
        return System.currentTimeMillis() - base;
    }

    public static MapDbWalStore getInstance() {
        return INSTANCE;
    }

    public static void setInstance(MapDbWalStore instance) {
        INSTANCE = instance;
    }

    /**
     * 启动时检测是否需要恢复。
     * <p>
     * 检查 WAL 中是否有未 Checkpoint 的记录。如果有，说明上次运行时
     * 有数据写入了 WAL 但未成功持久化到 MongoDB（宕机场景）。
     *
     * @return true 表示需要恢复
     */
    public boolean checkNeedRecover() {
        try {
            this.needRecover = reader.hasUncheckpointedRecords(0);
            if (needRecover) {
                List<WalRecord> records = reader.readSinceLastCheckpoint(0);
                log.warn("[WAL恢复] 检测到 {} 条未 Checkpoint 的 WAL 记录，需要恢复", records.size());
            } else {
                log.info("[WAL恢复] WAL 数据完整，无需恢复");
            }
            return needRecover;
        } catch (Exception e) {
            log.error("[WAL恢复] 检测恢复状态失败: {}", e.getMessage(), e);
            return false;
        }
    }

    /**
     * 执行恢复：将未 Checkpoint 的 WAL 记录重放到 MongoDB。
     * <p>
     * 恢复流程：
     * <ol>
     *   <li>读取最后一个 Checkpoint 之后的所有 WAL 记录</li>
     *   <li>按顺序重放到 MongoDB（通过 RecoverCallback）</li>
     *   <li>重放成功后写入新的 Checkpoint</li>
     *   <li>截断旧的 WAL 文件</li>
     * </ol>
     *
     * @return 恢复的记录数
     */
    public int recover() {
        if (recoverCallback == null) {
            log.warn("[WAL恢复] RecoverCallback 未设置，无法恢复");
            return 0;
        }

        List<WalRecord> records = reader.readSinceLastCheckpoint(0);
        if (records.isEmpty()) {
            log.info("[WAL恢复] 无需恢复的记录");
            return 0;
        }

        log.info("[WAL恢复] 开始恢复 {} 条记录...", records.size());

        // 按 key 合并（保持时间顺序语义）：
        //   - 全量 PUT：覆盖该 key 的所有旧记录（增量与删除一并清除）
        //   - 增量 PUT_DELTA：同 key 的 $set 字段累积合并（后写覆盖同名字段）
        //   - DELETE：标记删除（最后统一重放）
        Map<String, JsonObject> fullDocs = new LinkedHashMap<>();
        Map<String, JsonObject> deltaSets = new LinkedHashMap<>();
        Map<String, String> deleteKeys = new LinkedHashMap<>();

        for (WalRecord record : records) {
            String[] parts = record.key().split(":", 2);
            if (parts.length != 2) {
                continue;
            }
            switch (record.type()) {
                case WalRecord.TYPE_PUT -> {
                    fullDocs.put(record.key(), new JsonObject(record.value()));
                    deltaSets.remove(record.key());
                    deleteKeys.remove(record.key());
                }
                case WalRecord.TYPE_PUT_DELTA -> {
                    JsonObject set = new JsonObject(record.value());
                    deltaSets.computeIfAbsent(record.key(), k -> new JsonObject()).mergeIn(set, true);
                    deleteKeys.remove(record.key());
                }
                case WalRecord.TYPE_DELETE -> deleteKeys.put(record.key(), parts[1]);
                default -> { /* 未知类型跳过 */ }
            }
        }

        int successCount = 0;
        int failCount = 0;

        // 1. 全量记录：合并其后的增量字段后整体 Replace 重放
        for (Map.Entry<String, JsonObject> e : fullDocs.entrySet()) {
            String[] parts = e.getKey().split(":", 2);
            try {
                JsonObject doc = e.getValue();
                JsonObject delta = deltaSets.remove(e.getKey());
                if (delta != null && !delta.isEmpty()) {
                    doc.mergeIn(delta, true);
                }
                recoverCallback.replayPut(parts[0], doc);
                successCount++;
            } catch (Exception ex) {
                failCount++;
                log.error("[WAL恢复] 重放全量记录失败: key={}, error={}", e.getKey(), ex.getMessage());
            }
        }

        // 2. 纯增量记录：同 key 合并为一次 $set 更新重放
        for (Map.Entry<String, JsonObject> e : deltaSets.entrySet()) {
            String[] parts = e.getKey().split(":", 2);
            if (e.getValue().isEmpty()) {
                continue;
            }
            try {
                recoverCallback.replayUpdate(parts[0], Long.parseLong(parts[1]), e.getValue());
                successCount++;
            } catch (Exception ex) {
                failCount++;
                log.error("[WAL恢复] 重放增量记录失败: key={}, error={}", e.getKey(), ex.getMessage());
            }
        }

        // 3. 删除记录
        for (Map.Entry<String, String> e : deleteKeys.entrySet()) {
            String[] parts = e.getKey().split(":", 2);
            try {
                recoverCallback.replayDelete(parts[0], e.getValue());
                successCount++;
            } catch (Exception ex) {
                failCount++;
                log.error("[WAL恢复] 重放删除记录失败: key={}, error={}", e.getKey(), ex.getMessage());
            }
        }

        // 恢复完成后写入 Checkpoint —— 仅全部重放成功时推进；
        // 有失败记录就 checkpoint 会把它们标成“已安全”，下次恢复直接跳过（数据永久丢失）。
        // 重放是幂等的（全量 PUT 覆盖 / DELETE 末位胜出），保留记录下次恢复重试无害。
        if (failCount == 0) {
            try {
                writer.writeCheckpoint();
                log.info("[WAL恢复] 恢复完成: 成功={}, 失败={}", successCount, failCount);
            } catch (IOException e) {
                log.error("[WAL恢复] 写入恢复 Checkpoint 失败: {}", e.getMessage());
            }
        } else {
            log.error("[WAL恢复] {} 条记录重放失败，保留未 checkpoint 状态待下次恢复重试 (成功={})",
                    failCount, successCount);
        }

        return successCount;
    }

    /**
     * 写入 WAL 记录（在 MongoDB 写入之前调用）。
     * <p>
     * <b>调用时机</b>：MongoDB 写入之前先调用此方法。
     *
     * @param collectionName MongoDB 集合名
     * @param entityId       实体 ID
     * @param document       要写入的 Document
     * @throws IOException WAL 写入失败
     */
    public void writeAhead(String collectionName, long entityId, JsonObject document) throws IOException {
        String key = collectionName + ":" + entityId;
        String value = document.encode();
        long txnId = writer.nextTxnId();
        WalRecord record = WalRecord.put(txnId, key, value);
        writer.write(record);
    }

    /**
     * 批量写前日志（Group Commit：整批一次 fsync，替代逐条 {@link #writeAhead} 的每条 fsync）。
     * <p>
     * <b>调用时机</b>：攒批之后、逐条写 MongoDB 之前。
     * WAL 先行语义不变：任一 MongoDB 写入失败，整批 WAL 记录仍可用于恢复。
     *
     * @param ops 批量操作列表（全量 PUT 与增量 DELTA 混排）
     * @throws IOException WAL 写入失败（调用方应放弃本批，保持脏标记重试）
     */
    public void writeAheadBatch(List<PendingWrite> ops) throws IOException {
        if (ops == null || ops.isEmpty()) {
            return;
        }
        WalRecord[] records = new WalRecord[ops.size()];
        for (int i = 0; i < ops.size(); i++) {
            PendingWrite op = ops.get(i);
            String key = op.collectionName() + ":" + op.entityId();
            String value = op.document().encode();
            long txnId = writer.nextTxnId();
            records[i] = op.delta()
                    ? WalRecord.putDelta(txnId, key, value)
                    : WalRecord.put(txnId, key, value);
        }
        // WalWriter.writeBatch：整批写入后统一 flush + 一次 fsync
        writer.writeBatch(records);
    }

    /**
     * 批量写前日志的单条操作。
     *
     * @param collectionName MongoDB 集合名
     * @param entityId       实体 ID
     * @param document       全量 Document（全量单路径，见 doc/42 PR-B1/B4）
     * @param delta          已退役：持久化恒为全量 PUT（false）。保留字段仅为 WAL 记录格式
     *                       二进制兼容，勿再传 true（增量 $set 路径已随 channel update 一并删除）
     * @deprecated delta 语义退役（doc/42 PR-B4）：全量单路径下无增量记录，调用方一律传 false
     */
    @Deprecated
    public record PendingWrite(String collectionName, long entityId, JsonObject document, boolean delta) {
    }

    /**
     * 写入删除 WAL 记录。
     *
     * @param collectionName MongoDB 集合名
     * @param entityId       实体 ID
     * @throws IOException WAL 写入失败
     */
    public void writeDeleteAhead(String collectionName, long entityId) throws IOException {
        String key = collectionName + ":" + entityId;
        long txnId = writer.nextTxnId();
        WalRecord record = WalRecord.delete(txnId, key);
        writer.write(record);
    }

    // ==================== 异步写路径（专用写入域 + checkpoint 水位门控） ====================

    /**
     * 写线程内登记批次水位（早于真正写文件——checkpoint 门控任务在本任务之后执行，
     * FIFO 保证其必然看到本登记）。
     */
    private long registerOutstanding(Set<String> keys) {
        long seq = batchSeqGen.incrementAndGet();
        outstandingBatches.put(seq, keys);
        return seq;
    }

    /**
     * 异步批量写前日志（专用写入域；整批一次 fsync，成功后才允许派发数据库请求）。
     * <p>
     * 成功值 = 批次水位序号；调用方在对应数据<b>全部确认落库</b>后必须调
     * {@link #completeBatch(long)}，否则 checkpoint 将被永久门控（该记录保持可重放）。
     *
     * @param ops 批量操作列表（全量 PUT；delta 已退役恒 false）
     * @return 持久化完成（含 fsync）后 complete 的 Future，成功值为批次水位序号
     */
    public Future<Long> writeAheadBatchAsync(List<PendingWrite> ops) {
        if (ops == null || ops.isEmpty()) {
            return Future.succeededFuture(-1L);
        }
        Set<String> keys = new LinkedHashSet<>(ops.size() * 2);
        for (PendingWrite op : ops) {
            keys.add(op.collectionName() + ":" + op.entityId());
        }
        return writeDomain.submit(() -> {
            long seq = registerOutstanding(keys);
            try {
                writeAheadBatch(ops);
            } catch (IOException e) {
                // 写失败：批次未提交（数据请求尚未派发），解除登记，由调用方保留脏重试
                outstandingBatches.remove(seq);
                throw e;
            }
            return seq;
        });
    }

    /**
     * 异步写入删除 WAL 记录（专用写入域；成功后才允许派发 Mongo deleteOne）。
     *
     * @return 持久化完成（含 fsync）后 complete 的 Future，成功值为批次水位序号
     */
    public Future<Long> writeDeleteAheadAsync(String collectionName, long entityId) {
        String key = collectionName + ":" + entityId;
        Set<String> keys = new LinkedHashSet<>(Set.of(key));
        return writeDomain.submit(() -> {
            long seq = registerOutstanding(keys);
            try {
                writeDeleteAhead(collectionName, entityId);
            } catch (IOException e) {
                outstandingBatches.remove(seq);
                throw e;
            }
            return seq;
        });
    }

    /**
     * 批次确认落库：解除水位登记，并级联释放「key 集合被本次成功全量写覆盖」的更早批次。
     * <p>
     * 全量单路径下，更晚成功的批次对同 key 重写了完整文档（值语义覆盖），
     * 更早失败批次（ACK 失败后重试）的数据已随之安全，无需继续门控 checkpoint。
     * 调用方<b>只在对应数据确认落库成功时</b>调用；失败时保留登记（记录保持可重放）。
     *
     * @param batchSeq {@code writeAheadBatchAsync} / {@code writeDeleteAheadAsync} 返回的水位序号
     */
    public void completeBatch(long batchSeq) {
        if (batchSeq < 0) {
            return;
        }
        Set<String> keys = outstandingBatches.remove(batchSeq);
        if (keys == null) {
            return;
        }
        if (!outstandingBatches.isEmpty()) {
            outstandingBatches.headMap(batchSeq, false).entrySet()
                    .removeIf(e -> keys.containsAll(e.getValue()));
        }
    }

    /**
     * 当前是否有未确认落库的 WAL 批次（观测/测试用）。
     */
    public boolean hasOutstandingBatches() {
        return !outstandingBatches.isEmpty();
    }

    /**
     * 异步写 Checkpoint（专用写入域，任务内做门控判定）。
     * <p>
     * <b>门控</b>：任务在写线程 FIFO 执行——所有先提交的写入任务已完成（登记可见），
     * 此刻登记表非空即说明存在「已写 WAL 未确认落库」的记录，跳过本次 checkpoint
     * （返回成功，等下次确认后再试）；记录越界推进 checkpoint 会丢弃它们的重放机会。
     * checkpoint 成功后顺带截断旧 WAL 文件。
     */
    public Future<Void> checkpointAsync() {
        return writeDomain.submit(() -> {
            if (!outstandingBatches.isEmpty()) {
                log.debug("[WAL] checkpoint 门控跳过: {} 个批次未确认落库", outstandingBatches.size());
                return null;
            }
            writer.writeCheckpoint();
            lastCheckpointMs = System.currentTimeMillis();
            writer.truncateBefore(writer.getCurrentFileIndex());
            return null;
        }).mapEmpty();
    }

    /**
     * 同步 Checkpoint。与 {@link #checkpointAsync()} 走同一条写线程门控：
     * 还有未确认落库的批次时不写 checkpoint、不截断，避免把仍可重放的记录标成已安全。
     * 等待上限见 {@link WalDurabilityBudget#CHECKPOINT_AWAIT_MS}，短于写入域关闭预算。
     *
     * @throws IOException 写入失败或未在预算内完成
     */
    public void checkpoint() throws IOException {
        try {
            org.playmore.common.util.PmFuture.await(
                    checkpointAsync(), WalDurabilityBudget.CHECKPOINT_AWAIT_MS, java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            throw new IOException("WAL checkpoint 未完成", e);
        }
        if (hasOutstandingBatches()) {
            log.warn("[WAL] 同步 checkpoint 被未确认批次门控跳过, outstanding={}", outstandingBatches.size());
        }
    }

    /**
     * 截断旧的 WAL 文件（Checkpoint 成功后调用）。
     * <p>
     * 删除当前文件索引之前的所有 WAL 文件，释放磁盘空间。
     */
    public void truncateOldFiles() {
        writer.truncateBefore(writer.getCurrentFileIndex());
    }

    @Override
    public void close() throws IOException {
        if (ownedWriteDomain) {
            writeDomain.close();
        }
        writer.close();
    }

    /**
     * 恢复回调接口。
     * <p>
     * 把检查点之后的 WAL 记录重放到 MongoDB。
     */
    public interface RecoverCallback {

        /**
         * 重放 PUT 操作到 MongoDB。
         *
         * @param collectionName 集合名
         * @param document       Document（包含 _id）
         */
        void replayPut(String collectionName, JsonObject document);

        /**
         * 重放增量 $set 更新到 MongoDB（TYPE_PUT_DELTA 合并后的重放，文档必须已存在）。
         * <p>
         * 默认忽略（与仅实现全量重放的旧回调兼容）；增量恢复侧应实现为
         * {@code updateOne({_id: entityId}, {$set: setDelta})}。
         *
         * @param collectionName 集合名
         * @param entityId       实体 ID
         * @param setDelta       合并后的 $set 字段集
         */
        default void replayUpdate(String collectionName, long entityId, JsonObject setDelta) {
            // 默认忽略
        }

        /**
         * 重放 DELETE 操作到 MongoDB。
         *
         * @param collectionName 集合名
         * @param entityId       实体 ID 字符串
         */
        void replayDelete(String collectionName, String entityId);
    }
}
