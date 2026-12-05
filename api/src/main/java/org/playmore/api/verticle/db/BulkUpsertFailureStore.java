package org.playmore.api.verticle.db;

import io.vertx.core.json.JsonObject;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.circuit.CircuitBreaker;
import org.playmore.api.circuit.OverloadLevel;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.MongoDbMetric;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.zip.CRC32;

/**
 * 微批 bulkWrite 最终失败的持久化 WAL（分片独占 Writer + Group Force + 前缀 Checkpoint/Compact）。
 * <p>
 * <b>核心保障</b>：
 * <ul>
 *   <li><b>分片独占 Writer</b>：每个 {@code MongoDbActor} 分片持有独立的 WAL 文件与独占写入句柄，
 *       杜绝多分片共享同一文件导致的并发交错写与互删；</li>
 *   <li><b>Group Force</b>：整批失败操作一次性序列化写入 {@link FileChannel} 并单次 {@code force(true)} 落盘；</li>
 *   <li><b>明确 DURABLE 与 APPLIED ACK</b>：写入 WAL 仅返回 {@link AckStatus#DURABLE}（已落盘待重放）；
 *       只有重放真正写入 MongoDB 并得到确认后才算 {@link AckStatus#APPLIED}；</li>
 *   <li><b>交接不失保护 &amp; 前缀 Compact</b>：读取或交接给内存缓冲绝不清空 WAL；
 *       {@link #checkpointUpTo(long)} / {@link #compactUpTo(long)} 仅移除 {@code seq <= committedSeq}
 *       的已证明提交前缀，未提交尾部与并发新追加条目完整保留；</li>
 *   <li><b>WAL 损坏/满时拒绝关键新变更</b>：CRC 校验失败、JSON 损坏、IO 异常或超过临界水位时，
 *       立即置位 {@code readOnly/corrupted} 并触发 {@link CircuitBreaker} CRITICAL，拒绝新写，禁止声称成功后丢弃。</li>
 * </ul>
 *
 * @author playmore
 */
public final class BulkUpsertFailureStore implements AutoCloseable {

    private static final Logger log = LogManager.getLogger(BulkUpsertFailureStore.class);

    /** 默认 WAL 文件名（分片 0 兼容既有文件名，分片 >0 使用独立分片文件）。 */
    private static final String WAL_FILE_NAME = "bulk-failures.wal";

    /** 进程内活跃独占 Writer 登记表（防止同一路径被多个实例并发写）。 */
    private static final Set<Path> EXCLUSIVE_OWNERS = ConcurrentHashMap.newKeySet();

    /**
     * 持久化确认状态。
     */
    public enum AckStatus {
        /** 已确认写入 MongoDB（或经版本守卫证明同代际已落库） */
        APPLIED,
        /** 已持久化到分片独占 WAL 并完成 force 刷盘，但尚未应用到 MongoDB */
        DURABLE,
        /** 代际 / 围栏冲突，不可重试 */
        CONFLICT,
        /** WAL 只读/已满/已损坏，拒绝新变更 */
        REJECTED,
        /** MongoDB 与 WAL 均失败 */
        FAILED,
        /** 更新本身非法，按原增量重试不会成功 */
        NON_RETRYABLE
    }

    /**
     * 单条待写入 WAL 的失败操作。
     */
    public record FailureEntry(String collection, JsonObject query, JsonObject update) {
    }

    /**
     * WAL 追加回执（明确 DURABLE 语义与分配的序号范围）。
     */
    public record AppendReceipt(AckStatus status, long firstSeq, long lastSeq, int count) {

        public static AppendReceipt durable(long firstSeq, long lastSeq, int count) {
            return new AppendReceipt(AckStatus.DURABLE, firstSeq, lastSeq, count);
        }

        public static AppendReceipt rejected() {
            return new AppendReceipt(AckStatus.REJECTED, 0L, 0L, 0);
        }

        public static AppendReceipt failed() {
            return new AppendReceipt(AckStatus.FAILED, 0L, 0L, 0);
        }

        public boolean isDurable() {
            return status == AckStatus.DURABLE && count > 0;
        }
    }

    /**
     * WAL 中已持久化的条目（携带单调序号 {@code seq}）。
     */
    public record PersistedEntry(long seq, long ts, String collection, JsonObject query, JsonObject update, String rawLine) {
    }

    /**
     * 写操作最终回执（供调用方区分 APPLIED、DURABLE、CONFLICT、REJECTED、FAILED）。
     */
    public record WriteReceipt(long seq, long attrVersion, long walSeq, AckStatus status) {

        public boolean isApplied() {
            return status == AckStatus.APPLIED;
        }

        public boolean isDurable() {
            return status == AckStatus.DURABLE;
        }

        public boolean isConflict() {
            return status == AckStatus.CONFLICT;
        }

        public boolean isNonRetryable() {
            return status == AckStatus.NON_RETRYABLE;
        }
    }

    private final int shardIndex;
    private final boolean enabled;
    private final Path walFile;
    private final Path normalizedPath;
    private final long criticalThresholdBytes;
    private final boolean exclusiveRegistered;

    /** WAL 文件字节数（volatile：Prometheus 抓取线程读，Actor 线程写）。 */
    private volatile long sizeBytes;
    /** WAL 最老条目的时间戳（毫秒；0 = WAL 为空）。 */
    private volatile long oldestEntryMs;

    /** 只读保护标志（超过临界水位或损坏时置位，WAL 排空且健康时解除）。 */
    private volatile boolean readOnly;
    /** WAL 文件或底层存储是否损坏。 */
    private volatile boolean corrupted;

    /** 单调递增的 WAL 记录序号。 */
    private long lastAssignedSeq;
    /** 最近一次证明已提交到 MongoDB 的序号。 */
    private volatile long lastCommittedSeq;
    /** 累计执行 force(true) 的次数（供测试与诊断验证 Group Force）。 */
    private volatile long forceCount;

    /** 分片独占追加写通道（延迟打开）。 */
    private FileChannel channel;
    private volatile boolean closed;

    private BulkUpsertFailureStore(int shardIndex, boolean enabled, Path walFile,
                                   long criticalThresholdBytes, boolean claimExclusive) {
        this.shardIndex = shardIndex;
        this.enabled = enabled;
        this.walFile = walFile;
        this.normalizedPath = walFile.toAbsolutePath().normalize();
        this.criticalThresholdBytes = criticalThresholdBytes;
        if (claimExclusive && enabled) {
            if (!EXCLUSIVE_OWNERS.add(this.normalizedPath)) {
                throw new IllegalStateException("失败 WAL 分片 Writer 已被独占持有, shard="
                        + shardIndex + ", file=" + this.normalizedPath);
            }
            this.exclusiveRegistered = true;
        } else {
            this.exclusiveRegistered = false;
        }
    }

    /**
     * WAL 回放条目消费者（collection, query, update 三元组）。
     */
    @FunctionalInterface
    public interface ReplayHandler {

        /**
         * 处理一条回放条目。抛出异常表示回放未完成，已成功的前缀会被 compact，未完成部分保留待下次重试。
         */
        void accept(String collection, JsonObject query, JsonObject update);
    }

    /**
     * 带显式 ACK 状态的 WAL 回放处理器。
     * <p>返回 {@link AckStatus#APPLIED} 或 {@link AckStatus#CONFLICT} 时移除该条目。
     * 返回 {@link AckStatus#NON_RETRYABLE} 时先把原文追加到旁路文件，再从主 WAL 移除，避免一条坏记录堵住后面的前缀。
     * 其它状态或抛异常会停止推进，保留该条目及后续条目。
     */
    @FunctionalInterface
    public interface AckReplayHandler {
        AckStatus apply(PersistedEntry entry) throws Exception;
    }

    /**
     * 从配置构建默认分片（shard 0）。
     */
    public static BulkUpsertFailureStore fromConfig() {
        return fromConfig(0);
    }

    /**
     * 按分片下标从配置构建独占 WAL 存储（{@code mongodb.bulkUpsert.failure-wal.*}）。
     *
     * @param shardIndex 分片下标
     * @return 配置未启用时返回 null
     */
    public static BulkUpsertFailureStore fromConfig(int shardIndex) {
        boolean enabled = AppConfig.getBoolean("mongodb.bulkUpsert.failure-wal.enabled", true);
        if (!enabled) {
            return null;
        }
        String dir = AppConfig.getString("mongodb.bulkUpsert.failure-wal.dir", "data/mongo-bulk-failures");
        long threshold = AppConfig.getLong("mongodb.bulkUpsert.failure-wal.critical-threshold-bytes",
                64L * 1024 * 1024);
        Path walFile = resolveShardWalPath(Paths.get(dir), shardIndex);
        try {
            Files.createDirectories(walFile.getParent());
            // 已存在同路径残留登记时先尝试释放（兼容测试中未显式 close 的重建）
            EXCLUSIVE_OWNERS.remove(walFile.toAbsolutePath().normalize());
            BulkUpsertFailureStore store = new BulkUpsertFailureStore(shardIndex, true, walFile, threshold, true);
            store.refreshStats();
            store.registerGauges();
            if (store.sizeBytes > 0) {
                log.warn("[BulkFailureWal] 启动时检测到未排空的失败 WAL: shard={}, file={}, bytes={}，将进入回放重试",
                        shardIndex, walFile, store.sizeBytes);
            }
            return store;
        } catch (Exception e) {
            log.error("[BulkFailureWal] WAL 初始化失败，置 CRITICAL 保护: shard={}, error={}",
                    shardIndex, e.getMessage(), e);
            BulkUpsertFailureStore broken = new BulkUpsertFailureStore(shardIndex, true, walFile, threshold, false);
            broken.markCorrupted("WAL init failed: " + e.getMessage(), e);
            return broken;
        }
    }

    static Path resolveShardWalPath(Path dir, int shardIndex) {
        if (shardIndex <= 0) {
            return dir.resolve(WAL_FILE_NAME);
        }
        return dir.resolve("bulk-failures-shard-" + shardIndex + ".wal");
    }

    // ==================== 追加（失败路径：Group Force + 明确 DURABLE 回执） ====================

    /**
     * 追加一条最终失败的写操作（单条亦执行 force 刷盘）。
     *
     * @return true = 已落盘（DURABLE）；false = WAL 禁用/只读/损坏/写入失败
     */
    public synchronized boolean append(String collection, JsonObject query, JsonObject update) {
        return appendWithAck(collection, query, update).isDurable();
    }

    /**
     * 追加单条并返回明确回执。
     */
    public synchronized AppendReceipt appendWithAck(String collection, JsonObject query, JsonObject update) {
        if (collection == null || query == null || update == null) {
            return AppendReceipt.rejected();
        }
        return appendBatchWithAck(List.of(new FailureEntry(collection, query, update)));
    }

    /**
     * 批量追加并执行一次 Group Force（{@code FileChannel.force(true)}）。
     *
     * @param entries 待写入的失败操作列表
     * @return 追加回执（成功时为 {@link AckStatus#DURABLE}）
     */
    public synchronized AppendReceipt appendBatchWithAck(List<FailureEntry> entries) {
        if (!enabled || closed || readOnly || corrupted) {
            return AppendReceipt.rejected();
        }
        if (entries == null || entries.isEmpty()) {
            return AppendReceipt.rejected();
        }
        long now = System.currentTimeMillis();
        StringBuilder batchBuilder = new StringBuilder(entries.size() * 160);
        long firstSeq = 0L;
        long lastSeq = 0L;
        int validCount = 0;

        for (FailureEntry entry : entries) {
            if (entry == null || entry.collection() == null || entry.query() == null || entry.update() == null) {
                continue;
            }
            long seq = ++lastAssignedSeq;
            if (firstSeq == 0L) {
                firstSeq = seq;
            }
            lastSeq = seq;
            validCount++;
            long crc = computeCrc(seq, now, entry.collection(), entry.query(), entry.update());
            JsonObject line = new JsonObject()
                    .put("seq", seq)
                    .put("ts", now)
                    .put("c", entry.collection())
                    .put("q", entry.query())
                    .put("u", entry.update())
                    .put("crc", crc);
            batchBuilder.append(line.encode()).append('\n');
        }
        if (validCount == 0) {
            return AppendReceipt.rejected();
        }

        byte[] bytes = batchBuilder.toString().getBytes(StandardCharsets.UTF_8);
        try {
            ensureChannelOpen();
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            // Group Force：整批只执行一次物理刷盘
            channel.force(true);
            forceCount++;
            sizeBytes += bytes.length;
            if (oldestEntryMs == 0L) {
                oldestEntryMs = now;
            }
            for (FailureEntry entry : entries) {
                if (entry != null && entry.collection() != null) {
                    MetricsManager.increment(MongoDbMetric.BULK_WAL_APPEND, "collection", entry.collection());
                }
            }
            checkCriticalThreshold();
            return AppendReceipt.durable(firstSeq, lastSeq, validCount);
        } catch (IOException e) {
            lastAssignedSeq -= validCount;
            markCorrupted("WAL append/force failed: " + e.getMessage(), e);
            return AppendReceipt.failed();
        }
    }

    /** 超过临界水位：置只读 + 熔断 CRITICAL（收缩写入面，禁止 WAL 无界增长拖垮磁盘）。 */
    private void checkCriticalThreshold() {
        if (!readOnly && criticalThresholdBytes > 0 && sizeBytes >= criticalThresholdBytes) {
            readOnly = true;
            log.error("[BulkFailureWal] 失败 WAL 超过临界水位 {}B（当前 {}B, shard={}），置只读保护并熔断 CRITICAL；"
                    + "关键新变更与异步存档将被拒绝直至 WAL 回放排空", criticalThresholdBytes, sizeBytes, shardIndex);
            tripCritical("mongo bulk failure WAL over threshold: " + sizeBytes + "B");
        }
    }

    private void markCorrupted(String reason, Throwable cause) {
        this.corrupted = true;
        this.readOnly = true;
        closeChannelQuietly();
        log.error("[BulkFailureWal] 失败 WAL 损坏或不可用（shard={}, file={}），已拒绝新写并置 CRITICAL: {}",
                shardIndex, walFile, reason, cause);
        tripCritical("mongo bulk failure WAL corrupted: " + reason);
    }

    private static void tripCritical(String reason) {
        try {
            CircuitBreaker.trip(OverloadLevel.CRITICAL, reason, "bulk-failure-wal");
        } catch (Throwable t) {
            log.error("[BulkFailureWal] 熔断置位失败（不影响只读保护）: {}", t.getMessage());
        }
    }

    // ==================== 读取与回放（交接不删文件，仅移除已证明提交的前缀） ====================

    /**
     * 读取当前 WAL 中所有待回放条目（<b>只读不删</b>，交接期间持久保护不丢失）。
     */
    public synchronized List<PersistedEntry> readPending() throws IOException {
        recoverTempFileIfNeeded();
        if (!Files.exists(walFile) || Files.size(walFile) == 0L) {
            return List.of();
        }
        List<PersistedEntry> entries = new ArrayList<>();
        long syntheticSeq = 0L;
        try (BufferedReader reader = Files.newBufferedReader(walFile, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                PersistedEntry parsed = parseAndVerifyLine(line, ++syntheticSeq);
                entries.add(parsed);
                if (parsed.seq() > lastAssignedSeq) {
                    lastAssignedSeq = parsed.seq();
                }
            }
        } catch (CorruptedWalException e) {
            markCorrupted(e.getMessage(), e);
            throw e;
        }
        return entries;
    }

    /**
     * 带显式 ACK 的回放：逐条（或由调用方落库确认后）返回 {@link AckStatus}。
     * 已证明的 {@link AckStatus#APPLIED} / {@link AckStatus#CONFLICT}，以及已隔离的
     * {@link AckStatus#NON_RETRYABLE}，从连续前缀里移除。返回值只计前两类。
     */
    public synchronized int replayWithAck(AckReplayHandler handler) {
        if (!enabled || sizeBytes <= 0 || corrupted) {
            return 0;
        }
        Objects.requireNonNull(handler, "handler");
        final List<PersistedEntry> snapshot;
        try {
            snapshot = readPending();
        } catch (IOException e) {
            log.error("[BulkFailureWal] WAL 读取失败，保留文件待下次重试: shard={}, error={}",
                    shardIndex, e.getMessage());
            MetricsManager.increment(MongoDbMetric.BULK_WAL_REPLAY_FAIL);
            return 0;
        }
        if (snapshot.isEmpty()) {
            return 0;
        }

        long provenSeq = 0L;
        int committedCount = 0;
        int removedCount = 0;
        boolean aborted = false;

        for (PersistedEntry entry : snapshot) {
            try {
                AckStatus ack = handler.apply(entry);
                if (ack == AckStatus.APPLIED || ack == AckStatus.CONFLICT) {
                    provenSeq = entry.seq();
                    committedCount++;
                    removedCount++;
                } else if (ack == AckStatus.NON_RETRYABLE) {
                    if (!quarantine(entry)) {
                        aborted = true;
                        break;
                    }
                    provenSeq = entry.seq();
                    removedCount++;
                } else {
                    aborted = true;
                    log.warn("[BulkFailureWal] WAL 条目未获 APPLIED 确认（status={}），停止推进前缀: shard={}, seq={}",
                            ack, shardIndex, entry.seq());
                    break;
                }
            } catch (Exception e) {
                aborted = true;
                log.error("[BulkFailureWal] WAL 回放中断（已确认 {} 条，未提交后缀保留待重试）: shard={}, seq={}, error={}",
                        committedCount, shardIndex, entry.seq(), e.getMessage());
                break;
            }
        }

        if (removedCount > 0) {
            checkpointUpTo(provenSeq);
        }
        if (committedCount > 0) {
            MetricsManager.increment(MongoDbMetric.BULK_WAL_REPLAYED, committedCount);
        }
        if (aborted) {
            MetricsManager.increment(MongoDbMetric.BULK_WAL_REPLAY_FAIL);
        }
        return committedCount;
    }

    /**
     * 把无法按原样重试的条目追加到旁路文件。失败时主 WAL 必须留着这条，不能先删。
     */
    private boolean quarantine(PersistedEntry entry) {
        Path dead = walFile.resolveSibling(walFile.getFileName().toString() + ".dead");
        try {
            byte[] bytes = (entry.rawLine() + "\n").getBytes(StandardCharsets.UTF_8);
            try (FileChannel deadChannel = FileChannel.open(dead,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                ByteBuffer buf = ByteBuffer.wrap(bytes);
                while (buf.hasRemaining()) {
                    deadChannel.write(buf);
                }
                deadChannel.force(true);
            }
            MetricsManager.increment(MongoDbMetric.BULK_WAL_QUARANTINE);
            log.error("[BulkFailureWal] 条目无法按原样重试，已隔离并不再阻塞前缀: shard={}, seq={}, file={}",
                    shardIndex, entry.seq(), dead);
            return true;
        } catch (IOException e) {
            log.error("[BulkFailureWal] 隔离失败，条目留在主 WAL: shard={}, seq={}, error={}",
                    shardIndex, entry.seq(), e.getMessage());
            return false;
        }
    }

    /**
     * 按追加顺序回放 WAL 条目；若中途失败，<b>只移除已成功证明提交的前缀</b>，保留未提交后缀。
     *
     * @param handler 条目消费者
     * @return 本轮成功提交并从 WAL 移除的条目数
     */
    public synchronized int replay(ReplayHandler handler) {
        Objects.requireNonNull(handler, "handler");
        return replayWithAck(entry -> {
            handler.accept(entry.collection(), entry.query(), entry.update());
            return AckStatus.APPLIED;
        });
    }

    /**
     * Checkpoint / Compact：仅从 WAL 中移除 {@code seq <= committedSeq} 的已证明提交前缀，
     * 保留 {@code seq > committedSeq} 的未提交记录（含回放期间新追加的记录）。
     *
     * @param committedSeq 已证明在 MongoDB 提交的最大 WAL 序号
     * @return 实际移除的记录数
     */
    public synchronized int checkpointUpTo(long committedSeq) {
        return compactUpTo(committedSeq);
    }

    /**
     * Compact：仅移除 {@code seq <= committedSeq} 的前缀记录。
     */
    public synchronized int compactUpTo(long committedSeq) {
        if (committedSeq <= 0L || corrupted) {
            return 0;
        }
        List<PersistedEntry> current;
        try {
            current = readPending();
        } catch (IOException e) {
            log.error("[BulkFailureWal] compact 读取失败，保留原文件: shard={}, error={}", shardIndex, e.getMessage());
            return 0;
        }
        if (current.isEmpty()) {
            return 0;
        }

        List<PersistedEntry> remaining = new ArrayList<>();
        int removed = 0;
        for (PersistedEntry entry : current) {
            if (entry.seq() <= committedSeq) {
                removed++;
            } else {
                remaining.add(entry);
            }
        }
        if (removed == 0) {
            return 0;
        }

        closeChannelQuietly();
        try {
            if (remaining.isEmpty()) {
                try (FileChannel trunc = FileChannel.open(walFile,
                        StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                    trunc.force(true);
                }
                Files.deleteIfExists(tempWalPath());
                sizeBytes = 0L;
                oldestEntryMs = 0L;
            } else {
                StringBuilder sb = new StringBuilder(remaining.size() * 160);
                for (PersistedEntry entry : remaining) {
                    sb.append(entry.rawLine()).append('\n');
                }
                byte[] remBytes = sb.toString().getBytes(StandardCharsets.UTF_8);
                Path tmpFile = tempWalPath();
                try (FileChannel tmpChannel = FileChannel.open(tmpFile,
                        StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                    ByteBuffer buf = ByteBuffer.wrap(remBytes);
                    while (buf.hasRemaining()) {
                        tmpChannel.write(buf);
                    }
                    tmpChannel.force(true);
                }
                try (FileChannel mainChannel = FileChannel.open(walFile,
                        StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                    ByteBuffer buf = ByteBuffer.wrap(remBytes);
                    while (buf.hasRemaining()) {
                        mainChannel.write(buf);
                    }
                    mainChannel.force(true);
                }
                Files.deleteIfExists(tmpFile);
                sizeBytes = remBytes.length;
                oldestEntryMs = remaining.getFirst().ts();
            }
            lastCommittedSeq = Math.max(lastCommittedSeq, committedSeq);
            if (readOnly && !corrupted && (criticalThresholdBytes <= 0 || sizeBytes < criticalThresholdBytes)) {
                readOnly = false;
                log.warn("[BulkFailureWal] WAL 水位已回落（bytes={}），解除只读保护, shard={}", sizeBytes, shardIndex);
                try {
                    CircuitBreaker.reset("bulk failure WAL drained below threshold", "bulk-failure-wal");
                } catch (Throwable t) {
                    log.debug("[BulkFailureWal] 熔断复位失败: {}", t.getMessage());
                }
            }
            log.info("[BulkFailureWal] WAL 前缀 compact 完成: shard={}, committedSeq={}, removed={}, remaining={}, bytes={}",
                    shardIndex, committedSeq, removed, remaining.size(), sizeBytes);
            return removed;
        } catch (IOException e) {
            markCorrupted("WAL compact failed: " + e.getMessage(), e);
            return 0;
        }
    }

    // ==================== 观测与状态 ====================

    /** 当前 WAL 字节数（Gauge 供体）。 */
    public long sizeBytes() {
        return sizeBytes;
    }

    /** WAL 最老条目年龄（毫秒；空 WAL 返回 0）。 */
    public long oldestEntryAgeMs() {
        long oldest = oldestEntryMs;
        return oldest == 0L ? 0L : System.currentTimeMillis() - oldest;
    }

    /** 只读保护是否生效。 */
    public boolean isReadOnly() {
        return readOnly;
    }

    /** WAL 是否已损坏。 */
    public boolean isCorrupted() {
        return corrupted;
    }

    /** 是否应拒绝关键新变更（只读满水位或文件损坏）。 */
    public boolean isRejectingWrites() {
        return !enabled || closed || readOnly || corrupted;
    }

    /** 是否有条目待回放。 */
    public boolean hasPending() {
        return sizeBytes > 0;
    }

    /** 所属分片下标。 */
    public int shardIndex() {
        return shardIndex;
    }

    /** 累计 force(true) 次数（供验证 Group Force）。 */
    public long forceCount() {
        return forceCount;
    }

    /** 最近一次确认提交的 WAL 序号。 */
    public long lastCommittedSeq() {
        return lastCommittedSeq;
    }

    /** 仅供单测：直接置只读标志。 */
    void setReadOnlyForTest(boolean readOnly) {
        this.readOnly = readOnly;
    }

    /** 仅供单测：获取 WAL 文件路径。 */
    Path walFileForTest() {
        return walFile;
    }

    /**
     * 仅供单测：按指定目录与临界水位构建（默认分片 0）。
     */
    static BulkUpsertFailureStore forTest(Path dir, long criticalThresholdBytes) throws IOException {
        return forTest(dir, 0, criticalThresholdBytes, false);
    }

    /**
     * 仅供单测：按指定目录、分片下标与是否开启独占锁校验构建。
     */
    static BulkUpsertFailureStore forTest(Path dir, int shardIndex, long criticalThresholdBytes,
                                          boolean enforceExclusive) throws IOException {
        Path walFile = resolveShardWalPath(dir, shardIndex);
        Files.createDirectories(dir);
        if (!enforceExclusive) {
            EXCLUSIVE_OWNERS.remove(walFile.toAbsolutePath().normalize());
        }
        BulkUpsertFailureStore store = new BulkUpsertFailureStore(
                shardIndex, true, walFile, criticalThresholdBytes, enforceExclusive);
        store.refreshStats();
        return store;
    }

    @Override
    public synchronized void close() {
        closed = true;
        closeChannelQuietly();
        if (exclusiveRegistered) {
            EXCLUSIVE_OWNERS.remove(normalizedPath);
        }
    }

    // ==================== 内部工具 ====================

    private Path tempWalPath() {
        return walFile.resolveSibling(walFile.getFileName().toString() + ".tmp");
    }

    private void recoverTempFileIfNeeded() throws IOException {
        Path tmp = tempWalPath();
        if (Files.exists(tmp)) {
            long tmpSize = Files.size(tmp);
            long mainSize = Files.exists(walFile) ? Files.size(walFile) : 0L;
            if (mainSize == 0L && tmpSize > 0L) {
                byte[] bytes = Files.readAllBytes(tmp);
                try (FileChannel ch = FileChannel.open(walFile,
                        StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                    ByteBuffer buf = ByteBuffer.wrap(bytes);
                    while (buf.hasRemaining()) {
                        ch.write(buf);
                    }
                    ch.force(true);
                }
            }
            Files.deleteIfExists(tmp);
        }
    }

    /** 启动时从磁盘恢复字节数、最老条目时间戳、序号并校验完整性。 */
    private void refreshStats() throws IOException {
        recoverTempFileIfNeeded();
        if (!Files.exists(walFile)) {
            return;
        }
        sizeBytes = Files.size(walFile);
        if (sizeBytes == 0) {
            return;
        }
        try {
            List<PersistedEntry> entries = readPending();
            if (!entries.isEmpty()) {
                oldestEntryMs = entries.getFirst().ts();
                lastAssignedSeq = entries.getLast().seq();
            }
            checkCriticalThreshold();
        } catch (CorruptedWalException e) {
            // readPending 已调用 markCorrupted 置位 corrupted/readOnly 并触发 CRITICAL，保持该保护态返回实例
        }
    }

    private PersistedEntry parseAndVerifyLine(String line, long fallbackSeq) throws CorruptedWalException {
        final JsonObject obj;
        try {
            obj = new JsonObject(line);
        } catch (Exception e) {
            throw new CorruptedWalException("Invalid JSON in failure WAL: " + e.getMessage(), e);
        }
        String collection = obj.getString("c");
        JsonObject query;
        JsonObject update;
        try {
            query = obj.getJsonObject("q");
            update = obj.getJsonObject("u");
        } catch (Exception e) {
            throw new CorruptedWalException("Invalid query/update field in failure WAL", e);
        }
        if (collection == null || collection.isBlank() || query == null || update == null) {
            throw new CorruptedWalException("Missing required c/q/u fields in failure WAL");
        }
        long seq = obj.getLong("seq", fallbackSeq);
        long ts = obj.getLong("ts", 0L);
        Object crcObj = obj.getValue("crc");
        if (crcObj instanceof Number crcNum) {
            long expected = computeCrc(seq, ts, collection, query, update);
            if (crcNum.longValue() != expected) {
                throw new CorruptedWalException("CRC mismatch in failure WAL at seq=" + seq
                        + ", expected=" + expected + ", actual=" + crcNum.longValue());
            }
        }
        return new PersistedEntry(seq, ts, collection, query, update, line);
    }

    private static long computeCrc(long seq, long ts, String collection, JsonObject query, JsonObject update) {
        CRC32 crc = new CRC32();
        String payload = seq + "|" + ts + "|" + collection + "|" + query.encode() + "|" + update.encode();
        crc.update(payload.getBytes(StandardCharsets.UTF_8));
        return crc.getValue();
    }

    private void ensureChannelOpen() throws IOException {
        if (channel == null || !channel.isOpen()) {
            channel = FileChannel.open(walFile,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        }
    }

    private void registerGauges() {
        try {
            MetricsManager.gauge(MongoDbMetric.BULK_WAL_BYTES, this, BulkUpsertFailureStore::sizeBytes);
            MetricsManager.gauge(MongoDbMetric.BULK_WAL_OLDEST_AGE_MS, this, BulkUpsertFailureStore::oldestEntryAgeMs);
        } catch (Throwable t) {
            log.debug("[BulkFailureWal] 指标注册失败（不影响 WAL 功能）: {}", t.getMessage());
        }
    }

    private void closeChannelQuietly() {
        if (channel != null) {
            try {
                channel.close();
            } catch (IOException ignored) {
            }
            channel = null;
        }
    }

    /**
     * WAL 文件损坏异常。
     */
    public static final class CorruptedWalException extends IOException {
        public CorruptedWalException(String message) {
            super(message);
        }

        public CorruptedWalException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
