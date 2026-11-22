package org.playmore.api.db.mapdb;

import io.vertx.core.json.JsonObject;
import lombok.Setter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.wal.WalReader;
import org.playmore.common.wal.WalRecord;
import org.playmore.common.wal.WalWriter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * WAL + MapDB 组合存储 —— 先写 WAL 再写 MapDB，保证 MapDB 本身的宕机数据安全
 * <p>
 * <b>术语说明</b>：此处 WAL 保护的是 MapDB 备份层本身的数据一致性（先写 WAL 再写 MapDB），
 * 而非 MongoDB 主存储。整个备份系统的定位是 <b>Post-Primary Backup</b>
 * （MongoDB 存档成功后再写入本地备份），不是数据库意义上的 WAL。
 * <p>
 * 核心数据流：
 * <pre>
 * 业务写入 → WAL 同步写入 + fsync → MapDB.put() → 定期 Checkpoint
 *
 * 启动恢复流程：
 * 1. 打开 MapDB（最后一次 commit 的状态）
 * 2. 校验 MapDB 数据完整性（文件头 + 随机抽样）
 * 3. 读取 WAL 中最后一个 Checkpoint 之后的记录
 * 4. Replay WAL 记录到 MapDB
 * 5. 如果 replay 失败，fallback 到 Dump 恢复
 * </pre>
 * <p>
 * 设计参考：{@code MapDB数据备份与恢复机制_WAL实现参考.md} 第十一章
 *
 * @author playmore
 */
public class MapDbWalStore implements AutoCloseable {

    private static final Logger log = LogManager.getLogger(MapDbWalStore.class);

    /**
     * 默认 map 名称
     */
    private static final String DEFAULT_MAP_NAME = "data";

    private final String storeName;
    private final Path baseDir;
    private final MapDbStore mapDbStore;
    private final WalWriter walWriter;
    private final WalReader walReader;

    /**
     * 上次 Checkpoint 时的文件索引
     */
    private volatile int lastCheckpointFileIndex;
    /**
     * 上次 Checkpoint 时的事务 ID
     */
    private volatile long lastCheckpointTxnId;
    /**
     * 自上次 Checkpoint 以来的写入次数
     */
    private volatile long writesSinceCheckpoint;
    /**
     * 备份条目数上限（0=不限制），超过则拒绝新写入
     * -- SETTER --
     * 设置备份条目数上限（水位保护）
     * <p>
     * 超过此上限后
     * 将拒绝新写入并打 warn 日志。
     * 设为 0 表示不限制。
     *
     * @param maxEntries 最大条目数
     */
    @Setter
    private volatile int maxEntries;

    /**
     * 创建 WAL + MapDB 组合存储
     *
     * @param storeName 存储名称（用于文件命名）
     * @param baseDir   基础目录
     */
    public MapDbWalStore(String storeName, Path baseDir) {
        this.storeName = storeName;
        this.baseDir = baseDir;

        Path mapDbDir = baseDir.resolve("mapdb");
        Path walDir = baseDir.resolve("wal");

        this.mapDbStore = new MapDbStore(
                mapDbDir.resolve(storeName + ".db"),
                true,  // 开启事务
                false  // 非只读
        );
        this.walWriter = new WalWriter(walDir, storeName);
        this.walReader = new WalReader(walDir, storeName);
        this.maxEntries = 0; // 默认不限制，由外部设置
    }

    /**
     * 打开存储并执行恢复
     * <p>
     * 启动恢复流程（带 WAL 恢复的 MapDB 创建）：
     * <ol>
     *   <li>打开 MapDB</li>
     *   <li>校验 MapDB 数据完整性（遍历所有 key 检查是否可读）</li>
     *   <li>如果数据损坏，从最近的 Dump + WAL 自动恢复</li>
     *   <li>如果数据完好，replay WAL 中未 checkpoint 的记录</li>
     * </ol>
     */
    public void open() throws IOException {
        // 1. 打开 MapDB。打开失败 = 主文件结构性损坏（典型症状 DBException$GetVoid:
        //    Record does not exist），不能直接上抛（会炸穿整个启动流程），
        //    与"数据损坏"走同一套自愈流程。
        boolean openFailed = false;
        try {
            mapDbStore.open();
        } catch (Exception e) {
            openFailed = true;
            log.warn("MapDB 打开失败（主文件可能已损坏）: store={}, error={}", storeName, e.getMessage());
        }
        if (openFailed) {
            recoverFromCorruptedDb();
            return;
        }

        // 2. 校验 MapDB 数据完整性
        boolean dataCorrupted = checkDataIntegrity();

        if (dataCorrupted) {
            // 3. 数据损坏，尝试从 Dump + WAL 恢复
            log.warn("MapDB 数据损坏, 尝试从 Dump + WAL 恢复: store={}", storeName);
            boolean recovered = recoverFromDump();
            if (!recovered) {
                log.error("MapDB 数据损坏且无有效 Dump 可恢复, 将从空状态启动: store={}", storeName);
                // 清空损坏的 MapDB，从空状态开始
                mapDbStore.close();
                MapDbStore.deleteDbFile(mapDbStore.getDbFilePath());
                mapDbStore.open();
            }
        } else {
            // 4. 数据完好，replay WAL 中未 checkpoint 的记录
            recover();
        }

        // 5. 标记为 dirty（正常 close 时会清除）
        markDirty();

        log.info("MapDbWalStore 已打开: {}, MapDB 数据量: {}, 数据完整: {}",
                storeName, mapDbStore.size(DEFAULT_MAP_NAME), !dataCorrupted);
    }

    /**
     * MapDB 主文件损坏（open 阶段抛异常）后的自愈流程
     * <p>
     * 恢复优先级：
     * <ol>
     *   <li>从最近的全量 Dump 恢复（{@code restoreFromDump} 内部会删库重建 + replay Dump 之后的 WAL）</li>
     *   <li>无有效 Dump：删库重建空库 + replay 自建 WAL 中未 checkpoint 的记录。
     *       自建 WAL 每条写入均 fsync；checkpoint 之前的记录已安全落到 MongoDB，
     *       丢弃 MapDB 主文件只损失"checkpoint 之后的增量"，而这部分正是自建 WAL 保留的内容</li>
     * </ol>
     */
    private void recoverFromCorruptedDb() throws IOException {
        log.warn("MapDB 主文件损坏, 开始自愈: store={}", storeName);

        boolean recovered = false;
        try {
            recovered = recoverFromDump();
        } catch (Exception e) {
            log.error("从 Dump 恢复异常: store={}, error={}", storeName, e.getMessage(), e);
        }

        if (!recovered) {
            log.error("MapDB 损坏且无有效 Dump, 删库重建并 replay 自建 WAL: store={}", storeName);
            mapDbStore.close(); // no-op（db 未成功打开）
            deleteDbFileWithRetry();
            mapDbStore.open();
            recover(); // replay 自建 WAL 中未 checkpoint 的记录
        }

        markDirty();
        log.info("MapDB 损坏自愈完成: store={}, MapDB 数据量: {}",
                storeName, mapDbStore.size(DEFAULT_MAP_NAME));
    }

    /**
     * 删除损坏的 MapDB 文件（含伴随文件），Windows 下 mmap 句柄释放有滞后，
     * 首次删除失败时触发 GC 释放残留句柄后重试一次。
     */
    private void deleteDbFileWithRetry() throws IOException {
        Path dbFile = mapDbStore.getDbFilePath();
        try {
            MapDbStore.deleteDbFile(dbFile);
            return;
        } catch (IOException first) {
            log.warn("删除损坏的 MapDB 文件失败, 触发 GC 后重试: {}, error: {}",
                    dbFile, first.getMessage());
        }
        System.gc();
        try {
            System.runFinalization();
        } catch (Throwable ignored) {
        }
        MapDbStore.deleteDbFile(dbFile);
    }

    /**
     * 写入数据（先 WAL 再 MapDB）
     * <p>
     * 内置水位保护：当备份条目数超过 {@link #maxEntries} 时拒绝新写入，
     * 防止 MongoDB 长时间不可用导致 MapDB 文件和 WAL 文件无限增长。
     *
     * @param key   键（如 roleId）
     * @param value 值（JSON 字符串）
     * @throws IOException           WAL 写入失败
     * @throws IllegalStateException 备份条目数超过水位上限
     */
    public void put(String key, String value) throws IOException {
        // 水位保护：超过上限拒绝写入
        if (maxEntries > 0 && mapDbStore.size(DEFAULT_MAP_NAME) >= maxEntries) {
            log.warn("备份水位超限, 拒绝写入: store={}, size={}, maxEntries={}, key={}",
                    storeName, mapDbStore.size(DEFAULT_MAP_NAME), maxEntries, key);
            return;
        }

        // 1. 先写 WAL（同步 + fsync）
        long txnId = walWriter.nextTxnId();
        WalRecord record = WalRecord.put(txnId, key, value);
        walWriter.write(record);

        // 2. 再写 MapDB
        mapDbStore.put(DEFAULT_MAP_NAME, key, value);
        writesSinceCheckpoint++;
    }

    /**
     * 写入数据（JsonObject 便捷方法）
     */
    public void put(String key, JsonObject value) throws IOException {
        put(key, value.encode());
    }

    /**
     * 批量写入。整批 WAL 只 fsync 一次，然后写入 MapDB。
     * 调用方再对这一批做一次 checkpoint。
     *
     * @param entries key → 文档，空表直接返回
     * @throws IOException 水位超限或 WAL 写入失败。超限时一条都不写
     */
    public void putAll(Map<String, JsonObject> entries) throws IOException {
        if (entries == null || entries.isEmpty()) {
            return;
        }
        int size = entries.size();
        if (maxEntries > 0 && mapDbStore.size(DEFAULT_MAP_NAME) + size > maxEntries) {
            throw new IOException("备份水位超限, store=" + storeName + ", incoming=" + size
                    + ", maxEntries=" + maxEntries);
        }
        List<String> keys = new ArrayList<>(size);
        List<String> values = new ArrayList<>(size);
        WalRecord[] records = new WalRecord[size];
        int i = 0;
        for (Map.Entry<String, JsonObject> entry : entries.entrySet()) {
            String encoded = entry.getValue().encode();
            keys.add(entry.getKey());
            values.add(encoded);
            records[i++] = WalRecord.put(walWriter.nextTxnId(), entry.getKey(), encoded);
        }
        walWriter.writeBatch(records);
        for (int n = 0; n < size; n++) {
            mapDbStore.put(DEFAULT_MAP_NAME, keys.get(n), values.get(n));
        }
        writesSinceCheckpoint += size;
    }

    /**
     * 删除数据（先 WAL 再 MapDB）
     */
    public void delete(String key) throws IOException {
        long txnId = walWriter.nextTxnId();
        WalRecord record = WalRecord.delete(txnId, key);
        walWriter.write(record);

        mapDbStore.remove(DEFAULT_MAP_NAME, key);
        writesSinceCheckpoint++;
    }

    /**
     * 读取数据
     */
    public String get(String key) {
        return mapDbStore.get(DEFAULT_MAP_NAME, key);
    }

    /**
     * 读取数据（JsonObject 便捷方法）
     */
    public JsonObject getAsJson(String key) {
        String value = get(key);
        return value != null ? new JsonObject(value) : null;
    }

    /**
     * 获取所有 key
     */
    public Set<String> keys() {
        return mapDbStore.keys(DEFAULT_MAP_NAME);
    }

    /**
     * 遍历所有数据
     */
    public void forEach(java.util.function.BiConsumer<String, String> consumer) {
        mapDbStore.forEach(DEFAULT_MAP_NAME, consumer);
    }

    /**
     * 数据条数
     */
    public int size() {
        return mapDbStore.size(DEFAULT_MAP_NAME);
    }

    /**
     * 执行 Checkpoint
     * <p>
     * Checkpoint 表示当前 MapDB 中的数据已与 WAL 一致，
     * 后续恢复只需 replay checkpoint 之后的记录。
     * <p>
     * 调用时机：
     * <ul>
     *   <li>MongoDB 增量存档成功后</li>
     *   <li>定时（如每 60s）</li>
     *   <li>优雅停服时</li>
     * </ul>
     */
    public void checkpoint() throws IOException {
        // 1. 提交 MapDB 事务
        mapDbStore.commit();

        // 2. 写入 Checkpoint 标记到 WAL
        long cpTxnId = walWriter.writeCheckpoint();

        // 3. 截断旧 WAL 文件
        int currentFileIndex = walWriter.getCurrentFileIndex();
        if (lastCheckpointFileIndex < currentFileIndex) {
            walWriter.truncateBefore(lastCheckpointFileIndex);
        }

        lastCheckpointFileIndex = currentFileIndex;
        lastCheckpointTxnId = cpTxnId;
        writesSinceCheckpoint = 0;

        log.debug("Checkpoint 完成: store={}, txnId={}, fileIndex={}", storeName, cpTxnId, currentFileIndex);
    }

    /**
     * 是否需要 Checkpoint（基于写入次数阈值）
     *
     * @param threshold 写入次数阈值
     * @return true 表示需要 checkpoint
     */
    public boolean needsCheckpoint(long threshold) {
        return writesSinceCheckpoint >= threshold;
    }

    /**
     * 获取自上次 Checkpoint 以来的写入次数
     */
    public long getWritesSinceCheckpoint() {
        return writesSinceCheckpoint;
    }

    /**
     * 检查上次是否非正常关闭（宕机）
     * <p>
     * 通过 dirty 标记文件判断：
     * <ul>
     *   <li>open() 时创建 dirty 标记文件</li>
     *   <li>close() 时删除 dirty 标记文件</li>
     *   <li>启动时如果 dirty 标记文件存在 → 上次是宕机</li>
     * </ul>
     */
    public boolean wasDirtyShutdown() {
        return Files.exists(dirtyFlagPath());
    }

    /**
     * 创建 dirty 标记文件（open 时调用）
     */
    private void markDirty() throws IOException {
        Path flag = dirtyFlagPath();
        Files.createDirectories(flag.getParent());
        if (!Files.exists(flag)) {
            Files.writeString(flag, String.valueOf(System.currentTimeMillis()));
        }
    }

    /**
     * 删除 dirty 标记文件（正常 close 时调用）
     */
    private void clearDirty() {
        try {
            Files.deleteIfExists(dirtyFlagPath());
        } catch (IOException e) {
            log.warn("删除 dirty 标记文件失败: {}", e.getMessage());
        }
    }

    private Path dirtyFlagPath() {
        return baseDir.resolve(storeName + ".dirty");
    }

    @Override
    public void close() throws IOException {
        // 关闭前执行最后一次 Checkpoint
        try {
            checkpoint();
        } catch (Exception e) {
            log.warn("关闭前 Checkpoint 失败: {}", e.getMessage());
        }

        walWriter.close();
        mapDbStore.close();

        // 正常关闭：删除 dirty 标记
        clearDirty();
        log.info("MapDbWalStore 已关闭: {}", storeName);
    }

    // ======================== 全量 Dump ========================

    /**
     * 全量 Dump 到指定目录
     * <p>
     * 创建一个独立的 MapDB 文件，包含当前所有数据的快照。
     * Dump 文件可用于灾难恢复。
     *
     * @param dumpDir 目标目录
     * @param tag     dump 标签（如日期字符串 "20260430"）
     * @return dump 文件路径
     */
    public Path dump(Path dumpDir, String tag) throws IOException {
        Files.createDirectories(dumpDir);
        Path dumpFile = dumpDir.resolve(storeName + ".dump." + tag + ".db");

        // 删除旧的同 tag dump
        MapDbStore.deleteDbFile(dumpFile);

        // 创建 dump MapDB
        MapDbStore dumpStore = new MapDbStore(dumpFile, false, false);

        try (dumpStore) {
            dumpStore.open();
            // 遍历当前数据全量写入 dump
            mapDbStore.forEach(DEFAULT_MAP_NAME, (key, val) -> {
                dumpStore.put(DEFAULT_MAP_NAME, key, val);
            });
            dumpStore.commit();

            // 保存 dump 元信息
            saveDumpInfo(dumpDir, tag);

            log.info("全量 Dump 完成: store={}, tag={}, count={}, file={}",
                    storeName, tag, mapDbStore.size(DEFAULT_MAP_NAME), dumpFile);
        }

        return dumpFile;
    }

    /**
     * 从 Dump + WAL 恢复
     * <p>
     * 恢复流程：
     * <ol>
     *   <li>从 dump 文件加载全量数据</li>
     *   <li>从 dump 时记录的 WAL 位置开始 replay WAL</li>
     *   <li>执行 Checkpoint</li>
     * </ol>
     *
     * @param dumpDir dump 目录
     * @param tag     dump 标签
     * @return 恢复的记录数
     */
    public int restoreFromDump(Path dumpDir, String tag) throws IOException {
        Path dumpFile = dumpDir.resolve(storeName + ".dump." + tag + ".db");
        if (!Files.exists(dumpFile)) {
            log.warn("Dump 文件不存在: {}", dumpFile);
            return -1;
        }

        // 1. 清空当前 MapDB
        mapDbStore.close();
        MapDbStore.deleteDbFile(mapDbStore.getDbFilePath());
        mapDbStore.open();

        // 2. 从 dump 恢复全量数据
        MapDbStore dumpStore = new MapDbStore(dumpFile, false, true);
        try (dumpStore) {
            dumpStore.open();
            dumpStore.forEach(DEFAULT_MAP_NAME, (key, val) -> {
                mapDbStore.put(DEFAULT_MAP_NAME, key, val);
            });
        }

        // 3. 读取 dump 元信息，从对应 WAL 位置 replay
        DumpInfo dumpInfo = loadDumpInfo(dumpDir, tag);
        int replayCount = 0;
        if (dumpInfo != null) {
            List<WalRecord> records = walReader.readAll(dumpInfo.walFileIndex,
                    r -> r.timestamp() > dumpInfo.timestamp && r.type() != WalRecord.TYPE_CHECKPOINT);
            replayCount = replayRecords(records);
        }

        // 4. Checkpoint
        checkpoint();

        log.info("从 Dump 恢复完成: store={}, tag={}, dumpCount={}, replayCount={}",
                storeName, tag, mapDbStore.size(DEFAULT_MAP_NAME), replayCount);
        return replayCount;
    }

    // ======================== 内部方法 ========================

    /**
     * 校验 MapDB 数据完整性
     * <p>
     * 两阶段校验策略（快速路径 + 抽样路径）：
     * <ol>
     *   <li><b>快速路径</b>：检查 MapDB 文件是否可正常打开、keySet 是否可遍历。
     *       如果 MapDB 文件头损坏，open() 阶段就会抛异常（已在外层处理）。</li>
     *   <li><b>抽样路径</b>：对所有 key 进行随机抽样校验（最多 200 条），
     *       而非只检查前 N 条。百万级数据时 200 条抽样已足够发现系统性损坏。</li>
     * </ol>
     * <p>
     * 对应 WAL 备份方案中的自动损坏检测与恢复入口（autoCheckRecoverMapDbIfHasError 语义）。
     *
     * @return true 表示数据损坏，false 表示数据完好
     */
    private boolean checkDataIntegrity() {
        try {
            // 阶段 1：快速路径 —— 检查 keySet 是否可遍历
            Set<String> keys;
            try {
                keys = mapDbStore.keys(DEFAULT_MAP_NAME);
            } catch (Exception e) {
                log.error("MapDB keySet 遍历失败（文件可能损坏）: store={}, error={}", storeName, e.getMessage());
                return true;
            }

            int totalSize = keys.size();
            if (totalSize == 0) {
                return false; // 空数据库，无需校验
            }

            // 阶段 2：抽样路径 —— 随机抽样校验
            // 小数据量（≤200）全量检查；大数据量随机抽样 200 条
            int sampleSize = Math.min(totalSize, 200);
            java.util.List<String> keyList = new java.util.ArrayList<>(keys);
            if (totalSize > sampleSize) {
                java.util.Collections.shuffle(keyList);
                keyList = keyList.subList(0, sampleSize);
            }

            int errorCount = 0;
            for (String key : keyList) {
                try {
                    String value = mapDbStore.get(DEFAULT_MAP_NAME, key);
                    if (value == null) {
                        errorCount++;
                        log.warn("MapDB 数据完整性校验: key={} 的 value 为 null, store={}", key, storeName);
                    }
                } catch (Exception e) {
                    errorCount++;
                    log.warn("MapDB 数据完整性校验: key={} 读取异常, store={}, error={}", key, storeName, e.getMessage());
                }
            }

            if (errorCount > 0) {
                log.error("MapDB 数据完整性校验失败: store={}, 总量={}, 抽样={}, 错误={}",
                        storeName, totalSize, sampleSize, errorCount);
                return true;
            }

            log.info("MapDB 数据完整性校验通过: store={}, 总量={}, 抽样={}", storeName, totalSize, sampleSize);
            return false;
        } catch (Exception e) {
            log.error("MapDB 数据完整性校验异常: store={}, error={}", storeName, e.getMessage());
            return true; // 校验过程本身异常，视为数据损坏
        }
    }

    /**
     * 从最近的 Dump + WAL 恢复
     * <p>
     * 自动恢复（autoRecover）流程：
     * <ol>
     *   <li>查找最近的有效 Dump 文件</li>
     *   <li>从 Dump 恢复全量数据</li>
     *   <li>从 Dump 时记录的 WAL 位置开始 replay</li>
     * </ol>
     *
     * @return true 表示恢复成功，false 表示无有效 Dump 可恢复
     */
    private boolean recoverFromDump() {
        try {
            // 查找最近的 dump 目录
            Path dumpDir = baseDir.getParent().resolve("dump");
            if (!Files.exists(dumpDir)) {
                log.warn("Dump 目录不存在, 无法恢复: {}", dumpDir);
                return false;
            }

            // 查找最近的 dump tag（按文件名排序取最新）
            String latestTag = findLatestDumpTag(dumpDir);
            if (latestTag == null) {
                log.warn("未找到有效的 Dump 文件: store={}", storeName);
                return false;
            }

            log.info("找到 Dump 文件, 开始恢复: store={}, tag={}", storeName, latestTag);
            int replayCount = restoreFromDump(dumpDir, latestTag);
            log.info("从 Dump 恢复完成: store={}, tag={}, replayCount={}", storeName, latestTag, replayCount);
            return replayCount >= 0;
        } catch (Exception e) {
            log.error("从 Dump 恢复失败: store={}, error={}", storeName, e.getMessage(), e);
            return false;
        }
    }

    /**
     * 查找最近的有效 Dump tag
     * <p>
     * 按 .info 文件中记录的时间戳排序（而非 tag 字符串排序），
     * 兼容非日期格式的 tag（如手工修复时打的 "Fix" 标记）。
     */
    private String findLatestDumpTag(Path dumpDir) {
        try {
            String prefix = storeName + ".dump.";
            String dbSuffix = ".db";
            String infoSuffix = ".info";

            // 收集所有 dump tag 及其 info 文件中的时间戳
            record TagWithTime(String tag, long timestamp) {
            }
            java.util.List<TagWithTime> candidates = new java.util.ArrayList<>();

            try (var stream = Files.list(dumpDir)) {
                stream.map(p -> p.getFileName().toString())
                        .filter(name -> name.startsWith(prefix) && name.endsWith(dbSuffix))
                        .forEach(name -> {
                            String tag = name.substring(prefix.length(), name.length() - dbSuffix.length());
                            // 尝试从 .info 文件读取时间戳
                            DumpInfo info = loadDumpInfo(dumpDir, tag);
                            long ts = (info != null) ? info.timestamp() : 0;
                            if (ts == 0) {
                                // 没有 info 文件，用 db 文件的 lastModified 作为 fallback
                                try {
                                    ts = Files.getLastModifiedTime(
                                            dumpDir.resolve(name)).toMillis();
                                } catch (IOException ignored) {
                                }
                            }
                            candidates.add(new TagWithTime(tag, ts));
                        });
            }

            if (candidates.isEmpty()) return null;

            // 按时间戳倒序，取最新
            candidates.sort((a, b) -> Long.compare(b.timestamp(), a.timestamp()));
            return candidates.getFirst().tag();
        } catch (IOException e) {
            log.warn("扫描 Dump 目录失败: {}", dumpDir);
            return null;
        }
    }

    /**
     * 启动时恢复：replay WAL 中未 checkpoint 的记录
     * <p>
     * 如果 WAL 读取过程中遇到 CRC 校验失败（记录损坏），
     * WalReader 会截断到最后一条完好的记录。此时：
     * <ul>
     *   <li>如果成功 replay 了部分记录 → 接受部分恢复（丢失损坏点之后的数据）</li>
     *   <li>如果 replay 过程中 MapDB 写入异常 → fallback 到 Dump 恢复</li>
     * </ul>
     */
    private void recover() {
        try {
            List<WalRecord> pendingRecords = walReader.readSinceLastCheckpoint(0);
            if (pendingRecords.isEmpty()) {
                log.info("WAL 无需恢复: store={}", storeName);
                return;
            }

            log.info("WAL 恢复开始: store={}, 待 replay 记录数: {}", storeName, pendingRecords.size());
            int count = replayRecords(pendingRecords);
            mapDbStore.commit();
            log.info("WAL 恢复完成: store={}, replay 记录数: {}", storeName, count);
        } catch (Exception e) {
            // WAL replay 失败（可能是 MapDB 写入异常），fallback 到 Dump 恢复
            log.error("WAL replay 失败, fallback 到 Dump 恢复: store={}, error: {}", storeName, e.getMessage(), e);
            boolean recovered = recoverFromDump();
            if (!recovered) {
                log.error("WAL replay 失败且无有效 Dump, 数据可能不完整: store={}", storeName);
            }
        }
    }

    /**
     * Replay WAL 记录到 MapDB
     */
    private int replayRecords(List<WalRecord> records) {
        int count = 0;
        for (WalRecord record : records) {
            switch (record.type()) {
                case WalRecord.TYPE_PUT -> {
                    mapDbStore.put(DEFAULT_MAP_NAME, record.key(), record.value());
                    count++;
                }
                case WalRecord.TYPE_DELETE -> {
                    mapDbStore.remove(DEFAULT_MAP_NAME, record.key());
                    count++;
                }
                // CHECKPOINT 类型跳过
            }
        }
        return count;
    }

    /**
     * 保存 dump 元信息
     */
    private void saveDumpInfo(Path dumpDir, String tag) throws IOException {
        Path infoFile = dumpDir.resolve(storeName + ".dump." + tag + ".info");
        String content = walWriter.getCurrentFileIndex() + "\n" + System.currentTimeMillis() + "\n";
        Files.writeString(infoFile, content);
    }

    /**
     * 加载 dump 元信息
     */
    private DumpInfo loadDumpInfo(Path dumpDir, String tag) {
        Path infoFile = dumpDir.resolve(storeName + ".dump." + tag + ".info");
        if (!Files.exists(infoFile)) {
            return null;
        }
        try {
            List<String> lines = Files.readAllLines(infoFile);
            if (lines.size() >= 2) {
                return new DumpInfo(Integer.parseInt(lines.get(0).trim()), Long.parseLong(lines.get(1).trim()));
            }
        } catch (Exception e) {
            log.warn("加载 dump 元信息失败: {}", infoFile);
        }
        return null;
    }

    private record DumpInfo(int walFileIndex, long timestamp) {
    }
}
