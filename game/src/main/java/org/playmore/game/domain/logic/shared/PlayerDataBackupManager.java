package org.playmore.game.domain.logic.shared;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.db.UpdateGuardMissException;
import org.playmore.api.db.mapdb.MapDbWalStore;
import org.playmore.api.verticle.db.MongoShardRouter;
import org.playmore.api.verticle.msg.MongoOperateMsgBuilder;
import org.playmore.common.internal.proto.PbMongoOperateMsg;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.PlayerMetric;
import org.playmore.common.component.AutoBind;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.PmFuture;
import org.playmore.game.util.DbUtil;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 玩家数据本地备份管理器
 * <p>
 * 基于 MapDB + WAL 机制，为玩家数据提供本地备份层，防止 MongoDB 存档间隔内的数据丢失。
 * <p>
 * <b>术语说明</b>：本系统是 <b>Post-Primary Backup</b>（主存储成功后备份），而非严格意义的 WAL。
 * 严格的 WAL 应在业务逻辑应用数据之前写入。本系统的定位是：
 * <ul>
 *   <li>MongoDB 是主存储（Primary），存档成功后才触发备份</li>
 *   <li>MapDB + WAL 是本地备份层（Backup），用于宕机后将未落盘的增量补写回 MongoDB</li>
 *   <li>WAL 机制保护的是 MapDB 本身的数据安全（先写 WAL 再写 MapDB）</li>
 * </ul>
 * <p>
 * <b>数据流</b>：
 * <pre>
 * PlayerActor.markDirty()
 *   → saveDataIncremental()（每 5s）
 *     → MongoDB $set 增量更新（主存储）
 *     → 成功后提交到无锁缓冲队列
 *       → tick 统一消费：WAL 同步写入 + fsync → MapDB 写入
 *       → 定期 Checkpoint
 * </pre>
 * <p>
 * <b>线程安全</b>：写入缓冲使用 ConcurrentLinkedQueue（无锁），
 * 实际 WAL + MapDB 写入由定时 tick 单线程执行，无锁竞争。
 * <p>
 * <b>作用域</b>：{@code domain.logic.shared}（跨 PlayerActor 共享，字段 final + 线程安全类型）
 *
 * @author playmore
 */
@AutoBind
@org.playmore.api.annotation.PerVerticleInstance
public class PlayerDataBackupManager {

    private static final Logger log = LogManager.getLogger(PlayerDataBackupManager.class);

    /** 静态实例引用（供 PlayerActor 等非 Guice 管理的类访问） */
    private static volatile PlayerDataBackupManager INSTANCE;

    /**
     * 获取单例实例
     * <p>
     * 在 {@link #init()} 之后可用，之前返回 null。
     */
    public static PlayerDataBackupManager getInstance() {
        return INSTANCE;
    }

    /** 默认 Checkpoint 间隔（写入次数） */
    private static final long DEFAULT_CHECKPOINT_THRESHOLD = 100;
    /** 默认 Dump 间隔（秒） */
    private static final long DEFAULT_DUMP_INTERVAL_SEC = 86400; // 24 小时

    /** 玩家数据备份存储 */
    private final MapDbWalStore playerStore;
    /** 服务器数据备份存储 */
    private final MapDbWalStore serverStore;
    /**
     * 尚未写回 Mongo 的未确认增量。与成功存档镜像分开，避免整份备份被无守卫写回。
     */
    private MapDbWalStore pendingStore;
    /** 同一玩家同时只允许一次回放。 */
    private final Set<Long> replaying = ConcurrentHashMap.newKeySet();
    private final AtomicLong pendingSeq = new AtomicLong();
    /** 非空时替代 Mongo 写回，仅测试使用。 */
    private volatile PendingReplayWriter replayWriter;

    /** Checkpoint 写入次数阈值 */
    private final long checkpointThreshold;
    /** 上次 Dump 时间戳（秒） */
    private final AtomicLong lastDumpTimeSec;
    /** Dump 间隔（秒） */
    private final long dumpIntervalSec;
    /** 变更量驱动 Dump 的阈值（累计 N 次 put 后触发一次 Dump，0=禁用） */
    private final long dumpWriteThreshold;
    /** 自上次 Dump 以来的累计写入次数 */
    private final AtomicLong writesSinceLastDump;
    /** 是否已初始化 */
    private final AtomicBoolean initialized;
    /** 备份条目数上限（水位保护） */
    private final int maxBackupEntries;

    // ======================== 无锁写入缓冲 ========================
    /**
     * 写入缓冲队列（无锁）
     * <p>
     * PlayerActor 从各自的 Verticle 线程将备份数据提交到此队列，
     * 由定时 tick 统一消费写入 MapDB + WAL。
     * <p>
     * 这样做的好处：
     * <ul>
     *   <li>消除 WalWriter.ReentrantLock 在多 Verticle 线程上的竞争热点</li>
     *   <li>PlayerActor.saveNow() 不会被 WAL fsync 阻塞（异步化）</li>
     *   <li>自然形成 Group Commit，减少 fsync 次数</li>
     * </ul>
     */
    private final ConcurrentLinkedQueue<BackupEntry> writeBuffer;
    /** 缓冲刷盘与失败路径的同步 spill 共用，避免和 tick 并发写 MapDB。 */
    private final Object writeLock = new Object();

    /** 写入缓冲条目（unsetKeys = 本次 $unset 的字段名，可为空） */
    private record BackupEntry(String key, JsonObject data, java.util.List<String> unsetKeys) {}

    public PlayerDataBackupManager() {
        String baseDir = AppConfig.getString("backup.base-dir", "../backup");
        int serverId = AppConfig.getInt("treasure.game.server.id", 1);
        Path backupBase = Path.of(baseDir, "server_" + serverId);

        this.playerStore = new MapDbWalStore("player_data", backupBase.resolve("player"));
        this.serverStore = new MapDbWalStore("server_data", backupBase.resolve("server"));
        this.pendingStore = new MapDbWalStore("player_pending_replay", backupBase.resolve("player-pending"));

        this.checkpointThreshold = AppConfig.getLong("backup.checkpoint-threshold", DEFAULT_CHECKPOINT_THRESHOLD);
        this.dumpIntervalSec = AppConfig.getLong("backup.dump-interval-sec", DEFAULT_DUMP_INTERVAL_SEC);
        this.dumpWriteThreshold = AppConfig.getLong("backup.dump-write-threshold", 100_000);
        this.maxBackupEntries = AppConfig.getInt("backup.max-entries", 50_000);
        this.lastDumpTimeSec = new AtomicLong(0);
        this.writesSinceLastDump = new AtomicLong(0);
        this.initialized = new AtomicBoolean(false);
        this.writeBuffer = new ConcurrentLinkedQueue<>();
    }

    /**
     * 初始化备份管理器（启动时调用）
     * <p>
     * 打开所有 MapDbWalStore，自动执行 WAL 恢复。
     * <p>
     * 初始化失败（文件损坏且自愈失败等）时降级为禁用备份，不抛异常阻断启动。
     */
    public void init() {
        if (!initialized.compareAndSet(false, true)) {
            return;
        }

        boolean enabled = AppConfig.getBoolean("backup.enabled", true);
        if (!enabled) {
            log.info("数据备份功能已禁用");
            return;
        }

        try {
            playerStore.open();
            serverStore.open();
            pendingStore.open();

            // 设置水位保护上限
            playerStore.setMaxEntries(maxBackupEntries);

            INSTANCE = this;
            log.info("数据备份管理器初始化完成, player={}, server={}, pending={}, maxEntries={}",
                    playerStore.size(), serverStore.size(), pendingStore.size(), maxBackupEntries);
        } catch (Exception e) {
            // 备份层故障降级：MongoDB 是主存储，备份层丢失只影响宕机增量恢复，
            // 不让备份层故障阻断整个游戏服启动。回滚 initialized 使 isEnabled()=false，
            // 所有备份入口（tick/put/detectAndRecover/shutdown）自动短路。
            log.error("数据备份管理器初始化失败, 本次启动禁用数据备份（不影响主流程）: {}",
                    e.getMessage(), e);
            initialized.set(false);
            closeQuietly();
        }
    }

    /**
     * 启动时执行数据恢复检测（在 MongoDB 可用后调用）
     * <p>
     * 启动恢复（createMapDbWithRecover 语义）的核心逻辑：
     * <ol>
     *   <li>检查 MapDB 中是否有未落盘到 MongoDB 的备份数据</li>
     *   <li>如果有，将增量补写回 MongoDB（通过 EventBus 发送到 MongoDbActor）</li>
     *   <li>补写成功后执行 Checkpoint</li>
     * </ol>
     * <p>
     * <b>调用时机</b>：在 DataBackupComponent.afterStart() 中调用，
     * 此时所有组件已启动（包括 gRPC 传输层和 MongoDbActor）。
     *
     * @return 恢复结果
     */
    public RecoveryResult detectAndRecover() {
        if (!isEnabled()) return new RecoveryResult(0, 0, false);

        // 检查上次是否非正常关闭（宕机）
        // 正常停服时 MapDbWalStore.close() 会删除 dirty 标记文件
        // 如果 dirty 标记文件存在，说明上次是宕机
        boolean wasDirtyShutdown = playerStore.wasDirtyShutdown();
        if (!wasDirtyShutdown) {
            log.info("[启动恢复] 上次正常关闭，无需恢复");
            return new RecoveryResult(0, 0, false);
        }

        log.warn("[启动恢复] 检测到上次非正常关闭（宕机），开始恢复检测...");

        int totalBackupCount = playerStore.size();
        if (totalBackupCount == 0) {
            log.info("[启动恢复] 无备份数据，跳过恢复");
            return new RecoveryResult(0, 0, false);
        }

        log.info("[启动恢复] 发现 {} 条玩家备份数据，开始对比检测...", totalBackupCount);

        // 收集需要恢复的玩家 ID 和对应的增量数据
        List<RecoveryEntry> pendingRecoveries = new java.util.ArrayList<>();
        Set<String> backedUpIds = playerStore.keys();

        for (String roleIdStr : backedUpIds) {
            try {
                JsonObject backupData = playerStore.getAsJson(roleIdStr);
                if (backupData != null && !backupData.isEmpty()) {
                    pendingRecoveries.add(new RecoveryEntry(Long.parseLong(roleIdStr), backupData));
                }
            } catch (Exception e) {
                log.warn("[启动恢复] 读取备份数据失败, roleId: {}, error: {}", roleIdStr, e.getMessage());
            }
        }

        if (pendingRecoveries.isEmpty()) {
            log.info("[启动恢复] 无需恢复的数据");
            return new RecoveryResult(totalBackupCount, 0, false);
        }

        log.info("[启动恢复] 待恢复玩家数: {}，开始补写 MongoDB...", pendingRecoveries.size());

        int successCount = 0;
        int failCount = 0;

        for (RecoveryEntry entry : pendingRecoveries) {
            try {
                // 通过 EventBus 发送 MongoDB 更新操作到 MongoDbActor
                JsonObject query = new JsonObject().put("_id", entry.roleId);
                JsonObject update = new JsonObject().put("$set", entry.backupData);

                org.playmore.common.internal.proto.PbMongoOperateMsg msg =
                        org.playmore.api.verticle.msg.MongoOperateMsgBuilder.updateOne("role", query, update);
                // 走分片路由：恢复补写与该玩家后续的正常存档必须落到同一分片，
                // 否则补写可能与刚上线玩家的第一次存档乱序，把恢复出来的旧数据写回去
                org.playmore.api.verticle.db.MongoShardRouter.requestOperate(msg);

                successCount++;
                log.debug("[启动恢复] 补写成功, roleId: {}, fields: {}",
                        entry.roleId, entry.backupData.fieldNames());
            } catch (Exception e) {
                failCount++;
                log.error("[启动恢复] 补写失败, roleId: {}, error: {}", entry.roleId, e.getMessage());
            }
        }

        // 恢复完成后执行 Checkpoint（标记备份数据已成功落盘）
        if (successCount > 0) {
            checkpointAll();
        }

        log.info("[启动恢复] 完成！总备份: {}, 补写成功: {}, 补写失败: {}",
                totalBackupCount, successCount, failCount);

        return new RecoveryResult(totalBackupCount, successCount, failCount > 0);
    }

    /**
     * 恢复结果
     *
     * @param totalBackupCount 总备份数据条数
     * @param recoveredCount   成功补写到 MongoDB 的条数
     * @param hasError         是否有错误
     */
    public record RecoveryResult(int totalBackupCount, int recoveredCount, boolean hasError) {
        @Override
        public String toString() {
            return String.format("RecoveryResult{total=%d, recovered=%d, hasError=%s}",
                    totalBackupCount, recoveredCount, hasError);
        }
    }

    private record RecoveryEntry(long roleId, JsonObject backupData) {}

    /**
     * 玩家数据存档成功后回调（无锁，提交到写入缓冲）
     * <p>
     * 由 PlayerActor 从其 Verticle 线程调用，不会阻塞。
     * 实际写入 WAL + MapDB 由定时 tick 统一消费（Group Commit）。
     *
     * @param roleId 玩家 ID
     * @param update MongoDB 增量更新（$set 操作）
     */
    public void onPlayerSaveSuccess(long roleId, JsonObject update) {
        if (!isEnabled()) return;

        JsonObject setFields = update.getJsonObject("$set");
        // $unset 的字段名必须同步从备份中剔除，否则崩溃恢复会把已删除字段又写回 DB
        JsonObject unsetFields = update.getJsonObject("$unset");
        java.util.List<String> unsetKeys = unsetFields == null ? java.util.List.of()
                : new java.util.ArrayList<>(unsetFields.fieldNames());
        if ((setFields == null || setFields.isEmpty()) && unsetKeys.isEmpty()) return;

        // 无锁提交到缓冲队列，由 tick 统一消费
        writeBuffer.offer(new BackupEntry(String.valueOf(roleId),
                setFields == null ? new JsonObject() : setFields, unsetKeys));
        writesSinceLastDump.incrementAndGet();
    }

    /**
     * 把未确认增量同步写入本地 WAL 并 checkpoint，成功后再立待回放标记。
     * 只在 Mongo 存档失败、Actor 即将卸载时调用。标记要等带版本和 epoch 守卫的回写命中后才删除。
     *
     * @param ownerEpoch 这次增量所属的激活代际，回写时放进守卫
     * @return false = 备份层不可用或写入失败，调用方不得认为数据已持久
     */
    public boolean spillUnacked(long roleId, JsonObject update, long ownerEpoch) {
        if (!isEnabled() || update == null) {
            return false;
        }
        JsonObject setFields = update.getJsonObject("$set");
        JsonObject unsetFields = update.getJsonObject("$unset");
        boolean empty = (setFields == null || setFields.isEmpty())
                && (unsetFields == null || unsetFields.isEmpty());
        if (empty) {
            return true;
        }
        synchronized (writeLock) {
            onPlayerSaveSuccess(roleId, update);
            if (!flushWriteBuffer()) {
                return false;
            }
            try {
                if (playerStore.getWritesSinceCheckpoint() > 0) {
                    playerStore.checkpoint();
                }
            } catch (IOException e) {
                log.error("未确认增量 checkpoint 失败, roleId: {}, error: {}", roleId, e.getMessage());
                return false;
            }
            return rememberPending(roleId, update, ownerEpoch);
        }
    }

    /**
     * 玩家全量数据备份（用于创角、登录加载后）
     *
     * @param roleId  玩家 ID
     * @param fullDoc 全量 MongoDB Document
     */
    public void backupPlayerFull(long roleId, JsonObject fullDoc) {
        if (!isEnabled()) return;

        try {
            playerStore.put(String.valueOf(roleId), fullDoc);
        } catch (IOException e) {
            log.error("玩家全量备份失败, roleId: {}, error: {}", roleId, e.getMessage());
        }
    }

    /**
     * 获取玩家备份数据
     *
     * @param roleId 玩家 ID
     * @return 备份的 JsonObject，不存在返回 null
     */
    public JsonObject getPlayerBackup(long roleId) {
        if (!isEnabled()) return null;
        return playerStore.getAsJson(String.valueOf(roleId));
    }

    /**
     * 获取所有已备份的玩家 ID
     */
    public Set<String> getBackedUpPlayerIds() {
        if (!isEnabled()) return Set.of();
        return playerStore.keys();
    }

    /**
     * 服务器数据备份
     *
     * @param key   数据键（如 "server_config"）
     * @param value 数据值
     */
    public void backupServerData(String key, JsonObject value) {
        if (!isEnabled()) return;

        try {
            serverStore.put(key, value);
        } catch (IOException e) {
            log.error("服务器数据备份失败, key: {}, error: {}", key, e.getMessage());
        }
    }

    /**
     * 定时 tick（由外部定时器驱动，如每 60s 调用一次）
     * <p>
     * 执行：
     * <ul>
     *   <li>消费写入缓冲（Group Commit 写入 WAL + MapDB）</li>
     *   <li>检查并执行 Checkpoint</li>
     *   <li>检查并执行全量 Dump</li>
     *   <li>水位告警检查</li>
     * </ul>
     */
    public void tick() {
        if (!isEnabled()) return;

        try {
            synchronized (writeLock) {
                // 1. 消费写入缓冲（Group Commit）
                flushWriteBuffer();
                // 2. Checkpoint
                checkpointAll();
            }

            // 3. 定时 Dump 或变更量驱动 Dump
            long nowSec = System.currentTimeMillis() / 1000;
            boolean timeDriven = nowSec - lastDumpTimeSec.get() > dumpIntervalSec;
            boolean writeDriven = dumpWriteThreshold > 0 && writesSinceLastDump.get() >= dumpWriteThreshold;
            if (timeDriven || writeDriven) {
                // Dump 是 IO 密集操作，用虚拟线程执行，避免卡 Vert.x EventLoop
                Thread.startVirtualThread(() -> {
                    try {
                        dumpAll();
                        lastDumpTimeSec.set(System.currentTimeMillis() / 1000);
                        writesSinceLastDump.set(0);
                    } catch (Exception dumpEx) {
                        log.error("异步 Dump 失败: {}", dumpEx.getMessage(), dumpEx);
                    }
                });
            }

            // 4. 水位告警
            checkWaterLevel();
        } catch (Exception e) {
            log.error("备份 tick 异常: {}", e.getMessage(), e);
        }
    }

    /**
     * 消费写入缓冲：将队列中的备份数据批量写入 WAL + MapDB
     * <p>
     * 调用方持有 {@code writeLock}。多条记录合并后统一写入（Group Commit）。
     */
    private boolean flushWriteBuffer() {
        if (writeBuffer.isEmpty()) {
            return true;
        }

        // 收集本轮要写入的数据（同一 key 只保留最后一次）
        Map<String, JsonObject> merged = new java.util.LinkedHashMap<>();
        BackupEntry entry;
        int drainCount = 0;
        while ((entry = writeBuffer.poll()) != null && drainCount < 10_000) {
            String key = entry.key();
            JsonObject existing = merged.get(key);
            if (existing == null) {
                // 尝试从 MapDB 读取已有数据
                existing = playerStore.getAsJson(key);
                if (existing == null) existing = new JsonObject();
            }
            // 先剔除 $unset 字段（ext 删除通道），再合并 $set 字段（顺序保证删除生效）
            for (String unsetKey : entry.unsetKeys()) {
                existing.remove(unsetKey);
            }
            for (String field : entry.data().fieldNames()) {
                existing.put(field, entry.data().getValue(field));
            }
            merged.put(key, existing);
            drainCount++;
        }

        if (merged.isEmpty()) {
            return true;
        }

        // 批量写入 WAL + MapDB
        int writeCount = 0;
        boolean ok = true;
        for (var e : merged.entrySet()) {
            try {
                playerStore.put(e.getKey(), e.getValue());
                writeCount++;
            } catch (IOException ex) {
                ok = false;
                log.error("备份缓冲写入失败, key: {}, error: {}", e.getKey(), ex.getMessage());
            }
        }

        if (writeCount > 0) {
            log.debug("备份缓冲写入完成: 消费={}, 合并后写入={}", drainCount, writeCount);
        }
        return ok;
    }

    /**
     * 水位告警检查
     */
    private void checkWaterLevel() {
        int playerSize = playerStore.size();
        int warnThreshold = maxBackupEntries > 0 ? (int) (maxBackupEntries * 0.8) : 40_000;

        if (playerSize > warnThreshold) {
            log.warn("备份水位告警: playerStore.size={}, warnThreshold={}, maxEntries={}",
                    playerSize, warnThreshold, maxBackupEntries);
        }

        int bufferSize = writeBuffer.size();
        if (bufferSize > 1000) {
            log.warn("写入缓冲积压告警: writeBuffer.size={}", bufferSize);
        }
    }

    /**
     * 执行所有存储的 Checkpoint
     */
    public void checkpointAll() {
        try {
            if (playerStore.getWritesSinceCheckpoint() > 0) playerStore.checkpoint();
            if (serverStore.getWritesSinceCheckpoint() > 0) serverStore.checkpoint();
            if (pendingStore != null && pendingStore.getWritesSinceCheckpoint() > 0) pendingStore.checkpoint();
        } catch (IOException e) {
            log.error("Checkpoint 失败: {}", e.getMessage());
        }
    }

    /**
     * 执行所有存储的全量 Dump
     */
    public void dumpAll() {
        String tag = LocalDate.now().format(DateTimeFormatter.BASIC_ISO_DATE);
        int serverId = AppConfig.getInt("treasure.game.server.id", 1);
        Path dumpDir = Path.of(AppConfig.getString("backup.base-dir", "../backup"),
                "server_" + serverId, "dump");

        try {
            playerStore.dump(dumpDir, tag);
            serverStore.dump(dumpDir, tag);
            if (pendingStore != null) {
                pendingStore.dump(dumpDir, tag);
            }
            log.info("全量 Dump 完成, tag={}", tag);
        } catch (IOException e) {
            log.error("全量 Dump 失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 注册 Micrometer 监控指标
     * <p>
     * 在 DataBackupComponent.start() 中调用，暴露以下 Gauge：
     * <ul>
     *   <li>{@code backup.player.entries} — 玩家备份条目数</li>
     *   <li>{@code backup.player.wal.writes} — 自上次 Checkpoint 以来的 WAL 写入次数</li>
     *   <li>{@code backup.write.buffer.size} — 写入缓冲队列积压量</li>
     * </ul>
     */
    public void registerMetrics() {
        try {
            MetricsManager.gauge("backup.player.entries", this,
                    mgr -> mgr.isEnabled() ? mgr.playerStore.size() : 0);
            MetricsManager.gauge("backup.player.wal.writes", this,
                    mgr -> mgr.playerStore.getWritesSinceCheckpoint());
            MetricsManager.gauge("backup.write.buffer.size", this,
                    mgr -> mgr.writeBuffer.size());
            MetricsManager.gauge(PlayerMetric.BACKUP_PENDING, this,
                    mgr -> mgr.isEnabled() && mgr.pendingStore != null ? mgr.pendingStore.size() : 0);
            log.info("备份监控指标注册完成");
        } catch (Exception e) {
            log.warn("备份监控指标注册失败: {}", e.getMessage());
        }
    }

    /**
     * 优雅停服（确保所有数据落盘）
     */
    public void shutdown() {
        if (!isEnabled()) return;

        log.info("数据备份管理器开始停服...");
        try {
            // 停服前 flush 写入缓冲
            flushWriteBuffer();
            playerStore.close();
            serverStore.close();
            if (pendingStore != null) {
                pendingStore.close();
            }
            log.info("数据备份管理器停服完成");
        } catch (IOException e) {
            log.error("数据备份管理器停服失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 是否已启用
     */
    public boolean isEnabled() {
        return initialized.get() && AppConfig.getBoolean("backup.enabled", true);
    }

    /**
     * 静默关闭所有存储（初始化失败的降级清理）
     */
    private void closeQuietly() {
        closeQuietly("player", playerStore);
        closeQuietly("server", serverStore);
        closeQuietly("pending", pendingStore);
    }

    private void closeQuietly(String name, MapDbWalStore store) {
        try {
            store.close();
        } catch (Exception e) {
            log.warn("降级清理关闭存储失败: store={}, error: {}", name, e.getMessage());
        }
    }

    /**
     * 回放结果。{@link ReplayStatus#APPLIED} 与 {@link ReplayStatus#NONE} 才可以继续加载存档。
     */
    public enum ReplayStatus {
        /** 没有待回放标记 */
        NONE,
        /** 守卫命中并已清除标记 */
        APPLIED,
        /** 守卫命中 0 行，标记保留 */
        GUARD_MISS,
        /** 写回失败，标记保留 */
        FAILED,
        /** 同一玩家已有回放在进行 */
        IN_FLIGHT
    }

    /**
     * 测试注入待回放存储和写回函数。生产路径不调用。
     */
    void installReplayForTest(MapDbWalStore store, PendingReplayWriter writer) {
        this.pendingStore = store;
        this.replayWriter = writer;
        this.initialized.set(true);
    }

    /**
     * 把未确认增量记成待回放。调用方已持有 {@code writeLock}，且备份镜像 checkpoint 已成功。
     */
    boolean rememberPending(long roleId, JsonObject update, long ownerEpoch) {
        JsonObject record = new JsonObject()
                .put("update", update.copy())
                .put("ownerEpoch", ownerEpoch)
                .put("seq", pendingSeq.incrementAndGet())
                .put("spilledAt", System.currentTimeMillis());
        try {
            pendingStore.put(String.valueOf(roleId), record);
            pendingStore.checkpoint();
            return true;
        } catch (IOException e) {
            log.error("待回放标记写入失败, roleId: {}, error: {}", roleId, e.getMessage());
            return false;
        }
    }

    JsonObject pendingRecord(long roleId) {
        return pendingStore == null ? null : pendingStore.getAsJson(String.valueOf(roleId));
    }

    /**
     * 回放一名玩家的待回放增量。没有标记时直接返回 {@link ReplayStatus#NONE}。
     */
    public Future<ReplayStatus> replayPendingAsync(long roleId) {
        if (!isEnabled() || pendingStore == null) {
            return Future.succeededFuture(ReplayStatus.NONE);
        }
        if (!replaying.add(roleId)) {
            return Future.succeededFuture(ReplayStatus.IN_FLIGHT);
        }
        JsonObject record;
        synchronized (writeLock) {
            record = pendingStore.getAsJson(String.valueOf(roleId));
        }
        if (record == null) {
            replaying.remove(roleId);
            return Future.succeededFuture(ReplayStatus.NONE);
        }
        JsonObject update = record.getJsonObject("update");
        if (update == null) {
            replaying.remove(roleId);
            log.error("待回放记录缺少 update, roleId: {}", roleId);
            MetricsManager.increment(PlayerMetric.BACKUP_REPLAY_FAIL);
            return Future.succeededFuture(ReplayStatus.FAILED);
        }
        long epoch = record.getLong("ownerEpoch", 0L);
        long seq = record.getLong("seq", 0L);
        if (replayWriter != null) {
            try {
                replayWriter.write(roleId, update, epoch);
                return Future.succeededFuture(succeedReplay(roleId, seq));
            } catch (Throwable error) {
                return Future.succeededFuture(failReplay(roleId, epoch, error));
            } finally {
                replaying.remove(roleId);
            }
        }
        JsonObject query = DbUtil.roleVersionGuardedQuery(roleId, update, epoch);
        PbMongoOperateMsg msg = MongoOperateMsgBuilder.updateOneRequireMatch("role", query, update);
        return MongoShardRouter.<Object>futureOperate(msg)
                .map(body -> {
                    if (body instanceof Throwable error) {
                        return failReplay(roleId, epoch, error);
                    }
                    if (!Boolean.TRUE.equals(body)) {
                        log.error("待回放回包异常, roleId: {}, body: {}", roleId, body);
                        MetricsManager.increment(PlayerMetric.BACKUP_REPLAY_FAIL);
                        return ReplayStatus.FAILED;
                    }
                    return succeedReplay(roleId, seq);
                })
                .recover(error -> Future.succeededFuture(failReplay(roleId, epoch, error)))
                .onComplete(ar -> replaying.remove(roleId));
    }

    /**
     * 扫全部待回放标记。写回成功才删除；守卫打空只报错。
     */
    public void replayAllPending() {
        if (!isEnabled() || pendingStore == null) {
            return;
        }
        Set<String> keys;
        synchronized (writeLock) {
            keys = Set.copyOf(pendingStore.keys());
        }
        for (String key : keys) {
            long roleId;
            try {
                roleId = Long.parseLong(key);
            } catch (NumberFormatException e) {
                log.error("待回放 key 非法: {}", key);
                continue;
            }
            try {
                PmFuture.await(replayPendingAsync(roleId));
            } catch (Exception e) {
                log.error("待回放扫描失败, roleId: {}, error: {}", roleId, e.getMessage(), e);
            }
        }
    }

    private ReplayStatus succeedReplay(long roleId, long seq) {
        if (!clearPendingIfUnchanged(roleId, seq)) {
            MetricsManager.increment(PlayerMetric.BACKUP_REPLAY_FAIL);
            return ReplayStatus.FAILED;
        }
        MetricsManager.increment(PlayerMetric.BACKUP_REPLAY_SUCCESS);
        log.info("待回放已写回 Mongo, roleId: {}", roleId);
        return ReplayStatus.APPLIED;
    }

    private ReplayStatus failReplay(long roleId, long epoch, Throwable error) {
        if (UpdateGuardMissException.matches(error)) {
            MetricsManager.increment(PlayerMetric.BACKUP_REPLAY_GUARD_MISS);
            log.error("待回放守卫命中 0 行, 标记保留, roleId: {}, ownerEpoch: {}", roleId, epoch, error);
            return ReplayStatus.GUARD_MISS;
        }
        MetricsManager.increment(PlayerMetric.BACKUP_REPLAY_FAIL);
        log.error("待回放失败, 标记保留, roleId: {}, ownerEpoch: {}", roleId, epoch, error);
        return ReplayStatus.FAILED;
    }

    /**
     * 回放期间标记被替换则保留新记录，让下一次回放写最新增量。
     */
    private boolean clearPendingIfUnchanged(long roleId, long seq) {
        synchronized (writeLock) {
            JsonObject current = pendingStore.getAsJson(String.valueOf(roleId));
            if (current == null) {
                return true;
            }
            if (current.getLong("seq", -1L) != seq) {
                log.warn("待回放标记在回放期间被替换, 保留新标记, roleId: {}", roleId);
                return false;
            }
            try {
                pendingStore.delete(String.valueOf(roleId));
                if (pendingStore.getWritesSinceCheckpoint() > 0) {
                    pendingStore.checkpoint();
                }
                return true;
            } catch (IOException e) {
                log.error("清除待回放标记失败, roleId: {}, error: {}", roleId, e.getMessage());
                return false;
            }
        }
    }

    @FunctionalInterface
    interface PendingReplayWriter {
        void write(long roleId, JsonObject update, long ownerEpoch) throws Exception;
    }

    /**
     * 获取玩家数据备份存储（供高级操作使用）
     */
    public MapDbWalStore getPlayerStore() {
        return playerStore;
    }

    /**
     * 获取服务器数据备份存储
     */
    public MapDbWalStore getServerStore() {
        return serverStore;
    }
}
