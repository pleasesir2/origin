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
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;

/**
 * 微批 bulkWrite 最终失败的持久化 WAL（JSONL 追加日志）—— 丢存档风险的最后防线。
 * <p>
 * <b>解决的问题</b>：{@link BulkUpsertAggregator} 重试超限后的旧实现是「log.error + 丢弃」，
 * 意味着 MongoDB 长时间不可用期间的全部高频存档<b>静默蒸发</b>（3000 在线 × 每人 200ms
 * 节流，1 分钟即数万条增量）。本 WAL 把最终失败的操作以 JSONL 追加落盘：
 * <ul>
 *   <li><b>追加</b>：每条 = {@code {"ts":..,"c":collection,"q":query,"u":update}}，即时 flush
 *       （失败路径本来就低频，持久性优先于吞吐）；</li>
 *   <li><b>回放</b>：启动时 / 周期重试时按<b>追加顺序</b>整表回放进聚合器（顺序即提交顺序，
 *       旧值先回放、新值后回放，天然保证「新值最终覆盖旧值」；聚合器按 (collection,_id)
 *       去重合并同窗口重复项）；全部回放成功才清空文件（部分成功不清，靠 $set 幂等重放）；</li>
 *   <li><b>只读保护</b>：文件字节数超过 {@code critical-threshold-bytes}（默认 64MB）时
 *       置只读标志 + 置位 {@link CircuitBreaker} CRITICAL —— 异步写路径快速拒绝
 *       （新存档不再进聚合器，避免 WAL 无界增长），强一致路径（saveNow/停服 ACK）不受影响；
 *       WAL 回放排空后自动解除只读并复位熔断。</li>
 * </ul>
 * <p>
 * <b>指标</b>：{@code mongodb.bulk.wal.bytes}（Gauge）、{@code mongodb.bulk.wal.oldest.age.ms}
 * （Gauge，WAL 内最老条目年龄——「数据停留在文件里多久了」的直接观测）、
 * {@code mongodb.bulk.wal.append / .replayed / .replay.fail}（Counter）。
 * <p>
 * <b>线程模型</b>：append/replay 由所属 MongoDbActor 的 Verticle Context 线程串行调用；
 * sizeBytes/oldestAge 供 Prometheus 抓取线程读取，用 volatile 保证可见性。文件操作加
 * synchronized 兜底（防误用），正确用法下无竞争。
 * <p>
 * <b>配置</b>（{@code mongodb.bulkUpsert.failure-wal}）：
 * <pre>
 * mongodb.bulkUpsert.failure-wal {
 *   enabled = true
 *   dir = "data/mongo-bulk-failures"
 *   critical-threshold-bytes = 67108864   # 64MB，超过即只读保护 + CRITICAL
 * }
 * </pre>
 *
 * @author playmore
 */
public final class BulkUpsertFailureStore {

    private static final Logger log = LogManager.getLogger(BulkUpsertFailureStore.class);

    /** WAL 文件名（目录可配）。 */
    private static final String WAL_FILE_NAME = "bulk-failures.wal";

    private final boolean enabled;
    private final Path walFile;
    private final long criticalThresholdBytes;

    /** WAL 文件字节数（volatile：Prometheus 抓取线程读，Actor 线程写）。 */
    private volatile long sizeBytes;
    /** WAL 最老条目的时间戳（毫秒；0 = WAL 为空）。 */
    private volatile long oldestEntryMs;

    /** 只读保护标志（超过临界水位置位，WAL 排空解除）。 */
    private volatile boolean readOnly;

    /** 追加写句柄（延迟打开，避免启用但从未失败时的空文件）。 */
    private BufferedWriter writer;

    private BulkUpsertFailureStore(boolean enabled, Path walFile, long criticalThresholdBytes) {
        this.enabled = enabled;
        this.walFile = walFile;
        this.criticalThresholdBytes = criticalThresholdBytes;
    }

    /**
     * WAL 回放条目消费者（collection, query, update 三元组）。
     */
    @FunctionalInterface
    public interface ReplayHandler {

        /**
         * 处理一条回放条目。抛出异常表示回放环境不可用（如 MongoDB 仍故障），
         * {@link BulkUpsertFailureStore#replay(BulkUpsertFailureStore.ReplayHandler)}
         * 会中止并保留文件待下次重试。
         */
        void accept(String collection, JsonObject query, JsonObject update);
    }

    /**
     * 从配置构建（{@code mongodb.bulkUpsert.failure-wal.*}）。
     *
     * @return 配置未启用时返回 null（调用方按「禁用」语义处理）
     */
    public static BulkUpsertFailureStore fromConfig() {
        boolean enabled = AppConfig.getBoolean("mongodb.bulkUpsert.failure-wal.enabled", true);
        if (!enabled) {
            return null;
        }
        String dir = AppConfig.getString("mongodb.bulkUpsert.failure-wal.dir", "data/mongo-bulk-failures");
        long threshold = AppConfig.getLong("mongodb.bulkUpsert.failure-wal.critical-threshold-bytes",
                64L * 1024 * 1024);
        try {
            Path walFile = Paths.get(dir, WAL_FILE_NAME);
            Files.createDirectories(walFile.getParent());
            BulkUpsertFailureStore store = new BulkUpsertFailureStore(true, walFile, threshold);
            // 启动时恢复内存水位（文件可能残留上次未排空的失败记录）
            store.refreshStats();
            store.registerGauges();
            if (store.sizeBytes > 0) {
                log.warn("[BulkFailureWal] 启动时检测到未排空的失败 WAL: file={}, bytes={}，将进入回放重试",
                        walFile, store.sizeBytes);
            }
            return store;
        } catch (IOException e) {
            // WAL 自身不可用：不能让存档主链路挂掉——降级为「禁用 + ERROR 告警」
            log.error("[BulkFailureWal] WAL 初始化失败，失败兜底降级为丢弃告警: {}", e.getMessage(), e);
            return null;
        }
    }

    // ==================== 追加（失败路径） ====================

    /**
     * 追加一条最终失败的写操作。
     *
     * @param collection 集合名
     * @param query      更新条件（含 _id）
     * @param update     更新操作（含 $set/$unset）
     * @return true = 已落盘；false = WAL 禁用/只读/写入失败（调用方退回丢弃告警语义）
     */
    public synchronized boolean append(String collection, JsonObject query, JsonObject update) {
        if (!enabled || readOnly) {
            return false;
        }
        JsonObject line = new JsonObject()
                .put("ts", System.currentTimeMillis())
                .put("c", collection)
                .put("q", query)
                .put("u", update);
        try {
            if (writer == null) {
                writer = Files.newBufferedWriter(walFile, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            String json = line.encode();
            writer.write(json);
            // 显式 \n（而非 BufferedWriter.newLine() 的平台相关 \r\n）：
            // 保证「内存字节数核算 == 磁盘文件字节数」，跨平台一致且 JSONL 标准兼容
            writer.write('\n');
            writer.flush();
            sizeBytes += json.length() + 1;
            if (oldestEntryMs == 0L) {
                oldestEntryMs = line.getLong("ts");
            }
            MetricsManager.increment(MongoDbMetric.BULK_WAL_APPEND, "collection", collection);
            checkCriticalThreshold();
            return true;
        } catch (IOException e) {
            log.error("[BulkFailureWal] WAL 追加失败（退回丢弃语义）: collection={}, error={}",
                    collection, e.getMessage());
            return false;
        }
    }

    /** 超过临界水位：置只读 + 熔断 CRITICAL（收缩写入面，禁止 WAL 无界增长拖垮磁盘）。 */
    private void checkCriticalThreshold() {
        if (!readOnly && criticalThresholdBytes > 0 && sizeBytes >= criticalThresholdBytes) {
            readOnly = true;
            log.error("[BulkFailureWal] 失败 WAL 超过临界水位 {}B（当前 {}B），置只读保护并熔断 CRITICAL；"
                    + "异步存档将被快速拒绝直至 WAL 回放排空", criticalThresholdBytes, sizeBytes);
            try {
                CircuitBreaker.trip(OverloadLevel.CRITICAL,
                        "mongo bulk failure WAL over threshold: " + sizeBytes + "B", "bulk-failure-wal");
            } catch (Throwable t) {
                log.error("[BulkFailureWal] 熔断置位失败（不影响只读保护）: {}", t.getMessage());
            }
        }
    }

    // ==================== 回放（恢复路径） ====================

    /**
     * 按追加顺序回放全部 WAL 条目；<b>全部成功</b>后才清空文件并解除只读。
     * <p>
     * handler 抛异常（如 MongoDB 仍不可用）时立即中止，已回放的条目留在文件中
     * （下次重试会重复回放——玩家存档的 $set 幂等，重复回放结果一致）。
     *
     * @param handler 条目消费者（collection, query, update）
     * @return 成功回放并清空的条目数（0 = 无条目或回放失败）
     */
    public synchronized int replay(ReplayHandler handler) {
        if (!enabled || sizeBytes <= 0) {
            return 0;
        }
        int replayed = 0;
        try (BufferedReader reader = Files.newBufferedReader(walFile, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                JsonObject entry = new JsonObject(line);
                handler.accept(entry.getString("c"), entry.getJsonObject("q"), entry.getJsonObject("u"));
                replayed++;
            }
        } catch (IOException e) {
            log.error("[BulkFailureWal] WAL 读取失败，保留文件待下次重试: {}", e.getMessage());
            MetricsManager.increment(MongoDbMetric.BULK_WAL_REPLAY_FAIL);
            return 0;
        } catch (RuntimeException e) {
            // handler 抛出（Mongo 不可用等）：中止回放，保留文件
            log.error("[BulkFailureWal] WAL 回放中断（已回放 {} 条，文件保留待重试）: {}", replayed, e.getMessage());
            MetricsManager.increment(MongoDbMetric.BULK_WAL_REPLAY_FAIL);
            return 0;
        }
        // 全部回放成功：清空文件、复位水位与只读
        clearQuietly();
        MetricsManager.increment(MongoDbMetric.BULK_WAL_REPLAYED, replayed);
        log.info("[BulkFailureWal] WAL 回放完成并清空: entries={}", replayed);
        return replayed;
    }

    /** 清空 WAL 文件并复位全部水位/只读状态。 */
    private void clearQuietly() {
        try {
            closeWriterQuietly();
            Files.write(walFile, new byte[0], StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            log.warn("[BulkFailureWal] WAL 清空失败（下次启动会重复回放，$set 幂等安全）: {}", e.getMessage());
        }
        sizeBytes = 0;
        oldestEntryMs = 0;
        if (readOnly) {
            readOnly = false;
            log.warn("[BulkFailureWal] WAL 已排空，解除只读保护");
            try {
                CircuitBreaker.reset("bulk failure WAL drained", "bulk-failure-wal");
            } catch (Throwable t) {
                log.debug("[BulkFailureWal] 熔断复位失败: {}", t.getMessage());
            }
        }
    }

    // ==================== 观测 ====================

    /** 当前 WAL 字节数（Gauge 供体）。 */
    public long sizeBytes() {
        return sizeBytes;
    }

    /** WAL 最老条目年龄（毫秒；空 WAL 返回 0）。 */
    public long oldestEntryAgeMs() {
        long oldest = oldestEntryMs;
        return oldest == 0L ? 0L : System.currentTimeMillis() - oldest;
    }

    /** 只读保护是否生效（异步写应快速拒绝）。 */
    public boolean isReadOnly() {
        return readOnly;
    }

    /** 是否有条目待回放。 */
    public boolean hasPending() {
        return sizeBytes > 0;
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
     * 仅供单测：按指定目录与临界水位构建（绕过 AppConfig）。
     */
    static BulkUpsertFailureStore forTest(Path dir, long criticalThresholdBytes) throws IOException {
        Path walFile = dir.resolve(WAL_FILE_NAME);
        Files.createDirectories(dir);
        BulkUpsertFailureStore store = new BulkUpsertFailureStore(true, walFile, criticalThresholdBytes);
        store.refreshStats();
        return store;
    }

    // ==================== 内部工具 ====================

    /** 启动时从磁盘恢复字节数与最老条目时间戳。 */
    private void refreshStats() throws IOException {
        if (!Files.exists(walFile)) {
            return;
        }
        sizeBytes = Files.size(walFile);
        if (sizeBytes == 0) {
            return;
        }
        // 只需第一行的时间戳（最老条目）
        try (BufferedReader reader = Files.newBufferedReader(walFile, StandardCharsets.UTF_8)) {
            String first = reader.readLine();
            if (first != null && !first.isBlank()) {
                oldestEntryMs = new JsonObject(first).getLong("ts", 0L);
            }
        }
    }

    /** 注册 WAL 水位 Gauge（幂等性由「只 fromConfig 一次」保证）。 */
    private void registerGauges() {
        try {
            MetricsManager.gauge(MongoDbMetric.BULK_WAL_BYTES, this, BulkUpsertFailureStore::sizeBytes);
            MetricsManager.gauge(MongoDbMetric.BULK_WAL_OLDEST_AGE_MS, this, BulkUpsertFailureStore::oldestEntryAgeMs);
        } catch (Throwable t) {
            log.debug("[BulkFailureWal] 指标注册失败（不影响 WAL 功能）: {}", t.getMessage());
        }
    }

    private void closeWriterQuietly() {
        if (writer != null) {
            try {
                writer.close();
            } catch (IOException ignored) {
                // 关闭失败不影响清空逻辑
            }
            writer = null;
        }
    }
}
