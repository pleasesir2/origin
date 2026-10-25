package org.playmore.game.domain.logic.playerservice;

import io.vertx.core.json.JsonObject;
import lombok.Getter;
import lombok.Setter;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.config.AppContext;
import org.playmore.api.exception.GameError;
import org.playmore.api.exception.GameException;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.api.verticle.db.MongoShardRouter;
import org.playmore.api.verticle.eventbus.ActorMapKey;
import org.playmore.api.verticle.msg.MongoOperateMsgBuilder;
import org.playmore.common.concurrent.lock.CoroutineLockHold;
import org.playmore.common.concurrent.lock.CoroutineLocks;
import org.playmore.common.concurrent.lock.LockAcquireDeadline;
import org.playmore.common.config.AppConfig;
import org.playmore.common.internal.proto.PbMongoOperateMsg;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.msg.ChannelId;
import org.playmore.common.player.PlayerEntity;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.DisconnectReason;
import org.playmore.common.transport.proto.GatewayMessage;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.util.TimerDefine;
import org.playmore.common.transport.util.TracedTimer;
import org.playmore.game.component.net.NetComponent;
import org.playmore.game.domain.logic.playerservice.chat.ChatFanoutIndex;
import org.playmore.game.domain.logic.playerservice.role.Account;
import org.playmore.game.domain.logic.playerservice.role.DbRole;
import org.playmore.game.domain.logic.shared.PlayerDataBackupManager;
import org.playmore.game.domain.logic.shared.PlayerManagerComponent;
import org.playmore.game.lock.GameLockNamespace;
import org.playmore.game.util.ChannelUtil;
import org.playmore.game.util.DbUtil;
import org.playmore.game.util.ThrottledLogger;
import org.playmore.suspension.api.SuspensionScope;

import java.time.Duration;
import java.util.*;

/**
 * 玩家 Actor（Vert.x Verticle 模型）
 * <p>
 * 每个在线玩家对应一个 PlayerActor 实例，所有消息在同一 Verticle 上下文中串行执行，天然线程安全。
 *
 * @author playmore
 */
public class PlayerActor extends BaseVerticle implements PlayerEntity {

    private static final Logger log = LogManager.getLogger(PlayerActor.class);


    private final long roleId;

    @Setter
    @Getter
    private transient Account account;
    /**
     * 玩家数据库实体（持有增量追踪器）
     */
    @Getter
    private transient DbRole dbRole;
    /**
     * 上一次存储数据时间戳 单位: 秒
     */
    @Setter
    private transient int lastSaveTime;
    /**
     * 是否有未落盘的存档增量。
     */
    private boolean dbDirty;

    /**
     * 存档发送失败的重试缓存（$set/$unset 增量，按字段合并有界累积）。
     * <p>
     * 背景：收集增量后脏标记即被 {@code resetDirty} 清除，发送/落库失败时
     * 重新收集只能得到空增量（旧实现即在此静默丢数据）。此缓存保证失败数据不丢，
     * 在下一次存档 tick 优先以 ACK 确认模式重发，成功后才清除。
     */
    private transient JsonObject pendingRetryUpdate;

    /**
     * 全局未落盘脏玩家计数器（pull 式 Gauge 供 Micrometer 实时读取）
     */
    private static final java.util.concurrent.atomic.LongAdder DB_DIRTY_PLAYER_COUNT = new java.util.concurrent.atomic.LongAdder();

    /**
     * 静态方法：返回当前存在未落盘脏数据的在线玩家数。
     * <p>供 {@code PlayerMemoryMetrics} 注册 pull 式 Gauge {@code player.db.dirty.count} 使用。</p>
     *
     * @return 脏玩家数
     */
    public static long dbDirtyPlayerCount() {
        return DB_DIRTY_PLAYER_COUNT.sum();
    }

    private void setDbDirty(boolean dirty) {
        if (dbDirty != dirty) {
            if (dirty) {
                DB_DIRTY_PLAYER_COUNT.increment();
            } else {
                DB_DIRTY_PLAYER_COUNT.decrement();
            }
        }
        this.dbDirty = dirty;
    }

    /**
     * DB 节流定时器 ID（-1 表示未启动）。
     */
    private transient long syncTimerId = -1;

    /**
     * DB 节流定时器间隔（毫秒，v7）
     * <p>
     * 200ms 是一个平衡点：
     * - 足够快：即使服务器崩溃丢失的数据也在可接受范围内
     * - 足够慢：避免频繁 DB 写入，可以合并同一节流窗口内的多次变更
     * - 可配置：子类可覆盖 {@link #syncTickIntervalMs()} 调整
     */
    private static final long DEFAULT_SYNC_TICK_INTERVAL_MS = 200;

    /**
     * 是否无敌
     */
    @Setter
    @Getter
    private transient boolean strength;

    /**
     * 内存采样计数器（每 150 次 syncTick = 30s 上报一次）
     */
    private transient int memoryReportCounter;

    /**
     * 登录装配：部署前由 {@link PlayerManagerComponent} 注入的玩家存档文档。
     * <p>新角色为最小文档（_id/accountId/zoneId/createTime/ownerEpoch），老角色为完整存档。可为 null。</p>
     */
    @Setter
    private transient JsonObject initDoc;

    /**
     * 登录装配：是否新创建角色（true 则 {@link #start()} 中触发 {@link #dealAfterCreateRole()}）。
     */
    @Setter
    private transient boolean newRole;

    /**
     * 激活代际 fence（docs/refactor/52 §10.3）。{@code <=0} 表示未走激活路径，存档不加 epoch 条件。
     */
    @Getter
    private long ownerEpoch;

    // ==================== W2-2：慢玩家 kick 幂等状态 ====================
    // 状态在 PlayerSessionService#onKickSlowPlayer 读写（@ExternalSubscribe 宿主禁止可变实例字段，
    // 故寄存在本 Actor——@Subscribe 处理器与 Actor 同上下文串行，单线程模型保证线程安全）。

    /**
     * 最近一次慢玩家 kick 捕获的精确连接（同一连接重复 kick 幂等：最多关闭一次）。
     */
    private transient ChannelId lastKickedChannelId;

    /**
     * 最近一次 kick 处理时间（{@link System#nanoTime()}；0=从未 kick）。
     */
    private transient long lastKickNanos;

    public ChannelId lastKickedChannelId() {
        return lastKickedChannelId;
    }

    public long lastKickNanos() {
        return lastKickNanos;
    }

    public void markKicked(ChannelId channel, long nanos) {
        this.lastKickedChannelId = channel;
        this.lastKickNanos = nanos;
    }

    /**
     * 是否已在活跃索引里登记为在线（钉进 online 层，绝不淘汰）。只在本 Actor 线程读写，
     * 保证 markOnline / markOffline 严格成对：重复 rolelogin、重复登出都不会多钉或多解。
     */
    private transient boolean registeredOnline;

    /**
     * 限频日志器（废弃接口调用等风暴路径限频；订阅逻辑限频日志在 {@link PlayerSessionService}）。
     */
    private static final ThrottledLogger THROTTLED_LOG = ThrottledLogger.of(PlayerActor.class);

    /**
     * 物理断连出口（默认委托 {@link NetComponent#disconnectChannel}；测试可注入假实现）。
     * -- SETTER --
     * 注入物理断连出口（测试用；public 以便跨包联调测试注入）。
     *
     * @param disconnect 断连出口
     */
    @Setter
    @Getter
    private transient ChannelDisconnect channelDisconnect = PlayerActor::disconnectViaNetComponent;

    /**
     * 物理断连出口函数（W2-2  seam：生产 = NetComponent，测试 = 假实现）。
     */
    @FunctionalInterface
    public interface ChannelDisconnect {
        /**
         * 向精确 Gateway/Channel 发送物理断连命令。
         *
         * @param roleId     玩家 id
         * @param channelId  完整连接标识
         * @param reason     断连原因码
         * @param reasonText 可读原因
         */
        void disconnect(long roleId, PbChannelId channelId, DisconnectReason reason, String reasonText);
    }

    private static void disconnectViaNetComponent(long roleId, PbChannelId channelId,
                                                  DisconnectReason reason, String reasonText) {
        AppContext.getBean(ChatFanoutIndex.class).removeChannelIfCurrent(roleId, ChannelUtil.toChannelId(channelId));
        NetComponent netComponent = NetComponent.getInstance();
        if (netComponent == null) {
            log.warn("[PlayerActor] NetComponent 未就绪，跳过物理断连, roleId: {}", roleId);
            return;
        }
        netComponent.disconnectChannel(roleId, channelId, reason, reasonText);
    }

    public PlayerActor(long roleId) {
        this.roleId = roleId;
        this.dbRole = new DbRole(roleId);
    }

    public PlayerActor(long roleId, Account account) {
        super();
        this.roleId = roleId;
        this.account = account;
        this.dbRole = new DbRole(roleId);
    }

    @Override
    public void start() throws Exception {
        super.start();

        context.put(ActorMapKey.ACTOR_KEY, this);

        // 登录装配：加载存档数据（initDoc 由 PlayerManagerComponent 在部署前注入）。
        // 新角色（newRole）加载后触发创角逻辑。
        JsonObject doc = initDoc;
        if (doc != null) {
            Long epoch = doc.getLong("ownerEpoch");
            this.ownerEpoch = epoch == null ? 0L : epoch;
        }
        loadData(doc);
        if (newRole) {
            dealAfterCreateRole();
        }
        // initDoc 已消费，置空便于 GC
        initDoc = null;

        // DB 节流定时器。回调在当前 Verticle 上下文执行。
        syncTimerId = TracedTimer.setPeriodic(syncTickIntervalMs(),
                TimerDefine.PlayerFlushDb, roleId, _ -> tickFlushDbDirty());
    }

    @Override
    public void stop() throws Exception {
        // 停止同步定时器
        if (syncTimerId != -1) {
            vertx.cancelTimer(syncTimerId);
            syncTimerId = -1;
        }
        // 最后一次 flush。Mongo 失败时把未确认增量同步写入本地 WAL，写不进去就让卸载失败。
        if (!saveNow()) {
            PlayerDataBackupManager backup = PlayerDataBackupManager.getInstance();
            boolean spilled = backup != null && pendingRetryUpdate != null
                    && backup.spillUnacked(roleId, pendingRetryUpdate, ownerEpoch);
            if (!spilled) {
                throw new IllegalStateException(
                        "即时存档失败且本地 WAL 未能收下未确认增量, roleId=" + roleId);
            }
            log.warn("即时存档失败，未确认增量已写入本地 WAL, roleId: {}", roleId);
        }
        super.stop();
    }

    @Override
    public long getRoleId() {
        return roleId;
    }

    @Override
    protected String uniqueAddress() {
        return String.valueOf(roleId);
    }

    /**
     * 顶号踢旧连接（单角色互踢，安全审计 issue 4）：rolelogin 检测到 channelId 更替时调用。
     * <p>
     * 只发物理断连命令（{@code DUPLICATE_LOGIN}），<b>不做</b>本地登出/场景离场——
     * 旧连接断开后网关回调 disconnect 携带旧 channelId，{@code roleDisconnect} 的
     * 完整 channelId 匹配校验发现与已重绑的新 channelId 不符将忽略，新会话不受影响；
     * 旧连接自此无法再发任何业务消息（单设备互踢的实时会话撤销）。
     * <p>
     * 同账号维度的旧端无需处理：重新登录即 token 轮换，旧 token 在网关 CONFIRM
     * 阶段即被拦截（Redis 白名单查不到即拒绝）。
     *
     * @param previous 顶号前该角色绑定的旧连接（调用前 Account.channelId 尚未重绑）
     */
    public void kickPreviousChannel(ChannelId previous) {
        try {
            channelDisconnect.disconnect(roleId,
                    PbChannelId.newBuilder()
                            .setChannelId(previous.channelId())
                            .setGatewayServerId(previous.gatewayServerId())
                            .build(),
                    DisconnectReason.DISCONNECT_REASON_DUPLICATE_LOGIN,
                    "duplicate role login");
            MetricsManager.increment("player.rolelogin.kick_previous_channel");
            log.warn("[PlayerActor] 顶号踢旧连接, roleId: {}, previousChannel: {}@{}",
                    roleId, previous.channelId(), previous.gatewayServerId());
        } catch (Exception e) {
            MetricsManager.increment("player.rolelogin.kick_previous_channel.error");
            // best-effort：踢失败不影响本次登录（旧连接至多存活到空闲超时；
            // 网关侧 handleGatewayDisconnect 有 roleId+channelId 双重校验兜底）
            log.error("[PlayerActor] 顶号踢旧连接发送失败, roleId: {}, previousChannel: {}@{}, error: {}",
                    roleId, previous.channelId(), previous.gatewayServerId(), e.getMessage());
        }
    }

    /**
     * 全量存档：将所有功能数据序列化为 MongoDB Document
     *
     * @return MongoDB Document（全量）
     */
    public JsonObject saveDataFull() {
        return DbUtil.toDocument(roleId);
    }

    /**
     * 收集尚未落盘的增量。无待写增量时返回 null。
     */
    public JsonObject saveDataIncremental() {
        if (!dbDirty) {
            return null;
        }
        setDbDirty(false);
        return null;
    }

    /**
     * 即时存盘：立即将当前脏数据写入 DB
     * <p>
     * 适用于高价值操作（如充值、消耗钻石、交易等），
     * 确保关键数据变更不依赖定时存档的 5s 间隔。
     * <p>
     * 也用于优雅停服时的最终存档。
     * <p>
     * <b>调用方式</b>：在 PlayerActor 的 Verticle 上下文中调用（天然线程安全）。
     * <b>等待预算</b>（doc/54 §10.5）：从 {@code player-save.lock-wait-ms} 构造
     * {@code LockAcquireDeadline}（业务显式预算，不再依赖锁默认超时）。
     */
    public boolean saveNow() {
        if (!CoroutineLocks.isBound()) {
            try (SuspensionScope scope = SuspensionScope.openStrict("player.save.now")) {
                return saveNowUnlocked();
            }
        }

        long waitMillis = AppConfig.getLong("player-save.lock-wait-ms", 2000L);
        try (CoroutineLockHold ignored = CoroutineLocks.keyed().lockWrite(
                GameLockNamespace.PLAYER_ASSET, roleId,
                LockAcquireDeadline.after(Duration.ofMillis(waitMillis)));
             SuspensionScope _ = SuspensionScope.openStrict("player.save.now")) {
            return saveNowUnlocked();
        }
    }

    private boolean saveNowUnlocked() {
        // 优先重发上次失败缓存的增量（ACK 确认）；发不出去则本次失败，留给调用方重试
        if (!flushPendingRetryUpdate()) {
            return false;
        }

        // 执行增量存档
        JsonObject update = saveDataIncremental();
        if (update == null) {
            return true;
        }

        // 通过 EventBus request 发送到 MongoDbActor 执行 MongoDB 增量更新，等待 ACK
        long saveStartMs = System.currentTimeMillis();
        try {
            JsonObject query = DbUtil.roleVersionGuardedQuery(roleId, update, ownerEpoch);
            PbMongoOperateMsg msg = MongoOperateMsgBuilder.updateOne("role", query, update);
            // request 模式：同步等待 DB 层执行完成并返回结果（ACK 确认）。
            // 走分片路由：与本玩家的异步微批存档落到同一分片、共用同一写门闸，
            // 否则「saveNow 的新值」可能被「同期微批里的旧值」覆盖。
            MongoShardRouter.requestOperate(msg);
            org.playmore.common.metrics.MetricsManager.increment(org.playmore.common.metrics.impl.PlayerMetric.SAVE_NOW_SUCCESS);
            org.playmore.common.metrics.MetricsManager.cachedTimer(org.playmore.common.metrics.impl.PlayerMetric.SAVE_NOW_DURATION)
                    .record(System.currentTimeMillis() - saveStartMs, java.util.concurrent.TimeUnit.MILLISECONDS);
            log.info("即时存盘成功, roleId: {}, fields: {}", roleId, update.getJsonObject("$set", new JsonObject()).fieldNames());

            // MongoDB 存档成功后，写入本地 WAL + MapDB 备份
            try {
                PlayerDataBackupManager backupMgr = PlayerDataBackupManager.getInstance();
                if (backupMgr != null) {
                    backupMgr.onPlayerSaveSuccess(roleId, update);
                }
            } catch (Exception backupEx) {
                log.warn("本地备份写入失败（不影响主存档）, roleId: {}, error: {}", roleId, backupEx.getMessage());
            }
            return true;
        } catch (Exception e) {
            org.playmore.common.metrics.MetricsManager.increment(org.playmore.common.metrics.impl.PlayerMetric.SAVE_NOW_FAIL);
            log.error("即时存盘失败, roleId: {}, error: {}", roleId, e);
            // 存盘失败：脏标记已随收集重置，重新收集为空——缓存本次增量等待下次 tick 重发，
            // 同时保留 dbDirty 触发重试（旧实现的 setDbDirty(true) 重收集为空，等于无效重试）
            setDbDirty(true);
            cacheRetryUpdate(update);
            return false;
        }
    }

    /**
     * 重发上次存档失败缓存的增量（ACK 确认模式——缓存数据必须确认落库后才清除）。
     *
     * @return true=无待重发缓存或重发成功；false=重发失败（缓存保留，下次再试）
     */
    private boolean flushPendingRetryUpdate() {
        JsonObject retry = pendingRetryUpdate;
        if (retry == null) {
            return true;
        }
        try {
            JsonObject query = new JsonObject().put("_id", roleId);
            if (ownerEpoch > 0) {
                query.put("ownerEpoch", ownerEpoch);
            }
            PbMongoOperateMsg msg = MongoOperateMsgBuilder.updateOne("role", query, retry);
            MongoShardRouter.requestOperate(msg);
            pendingRetryUpdate = null;
            log.info("存档失败重试成功, roleId: {}", roleId);
            return true;
        } catch (Exception e) {
            log.error("存档失败重试仍失败, roleId: {}, error: {}", roleId, e.getMessage());
            return false;
        }
    }

    /**
     * 缓存发送失败的增量（与已缓存增量按 $set/$unset 字段合并，字段级覆盖、天然有界）。
     */
    private void cacheRetryUpdate(JsonObject update) {
        if (update == null) {
            return;
        }
        if (pendingRetryUpdate == null) {
            pendingRetryUpdate = update.copy();
            return;
        }
        JsonObject baseSet = pendingRetryUpdate.getJsonObject("$set");
        JsonObject incSet = update.getJsonObject("$set");
        if (baseSet != null && incSet != null) {
            baseSet.mergeIn(incSet, true);
        }
        JsonObject baseUnset = pendingRetryUpdate.getJsonObject("$unset");
        JsonObject incUnset = update.getJsonObject("$unset");
        if (incUnset != null) {
            if (baseUnset == null) {
                pendingRetryUpdate.put("$unset", incUnset.copy());
            } else {
                baseUnset.mergeIn(incUnset, true);
            }
        }
    }

    /**
     * DB 节流定时 tick。有未落盘增量时写出，并按间隔采样内存。
     */
    private void tickFlushDbDirty() {
        if (++memoryReportCounter >= 150) {
            memoryReportCounter = 0;
            PlayerMemoryMetrics metrics = PlayerMemoryMetrics.getInstance();
            if (metrics != null) {
                metrics.report(this);
            }
        }
        if (!dbDirty) {
            return;
        }
        try {
            saveDataIncrementalAsync();
        } catch (Exception e) {
            log.error("DB 节流存档异常, roleId: {}, error: {}", roleId, e);
        }
    }

    /**
     * 异步增量存档：发送到 MongoDB Verticle 但不等待返回。
     */
    private void saveDataIncrementalAsync() {
        if (!dbDirty) {
            return;
        }
        if (!flushPendingRetryUpdate()) {
            return;
        }
        JsonObject update = saveDataIncremental();
        if (update == null) {
            setDbDirty(false);
            return;
        }
        setDbDirty(false);
        try {
            JsonObject query = DbUtil.roleVersionGuardedQuery(roleId, update, ownerEpoch);
            PbMongoOperateMsg msg = MongoOperateMsgBuilder.updateOne("role", query, update);
            // fire-and-forget，不等 ACK。由 MongoWriteRouter 按 mongodb.bulkUpsert.enabled
            // 选路：启用时进微批聚合（同窗口按 collection 合并为一次 bulkWrite），否则走单条。
            org.playmore.api.verticle.db.MongoWriteRouter.sendAsyncUpdate(msg);
        } catch (Exception e) {
            log.error("异步存档发送失败, roleId: {}, error: {}", roleId, e);
            // 发送失败：脏标记已随收集重置，重新收集为空——缓存本次增量，
            // 下次 tick 优先重发（旧实现仅置 dbDirty=true，重收集为空，脏数据静默丢失）
            setDbDirty(true);
            cacheRetryUpdate(update);
            return;
        }

        // 本地备份必须覆盖本路径：常规脏数据 99% 走这里（200ms 节流），
        // saveNow 只覆盖充值/交易等少数高价值操作。若只在 saveNow 里备份，
        // 宕机时绝大部分玩家进度既没等到 MongoDB 确认、也不在 MapDB 里，直接丢失。
        try {
            PlayerDataBackupManager backupMgr = PlayerDataBackupManager.getInstance();
            if (backupMgr != null) {
                backupMgr.onPlayerSaveSuccess(roleId, update);
            }
        } catch (Exception backupEx) {
            // 备份失败不能反标 dbDirty：脏标记已随收脏重置，重试只会发出空更新
            log.error("本地备份写入失败（不影响主存档）, roleId: {}, error: ", roleId, backupEx);
        }
    }

    /**
     * 从 MongoDB 文档加载玩家数据。
     */
    public void loadData(JsonObject doc) {
        setDbDirty(false);
    }

    /**
     * DB 节流间隔（毫秒）。子类可覆盖。
     */
    protected long syncTickIntervalMs() {
        return DEFAULT_SYNC_TICK_INTERVAL_MS;
    }

    public ChannelId getChannelId() {
        if (account == null) {
            return null;
        }
        return account.getChannelId();
    }

    public boolean isOnline() {
        if (account == null) {
            return false;
        }
        return account.getChannelId() != null;
    }

    /**
     * 登录或创角之后需要处理的逻辑
     */
    public void dealAfterRoleLogin(boolean reConnect) {
        registerOnline();
    }

    public void dealAfterCreateRole() {
    }

    /**
     * 在 Actor 自身线程内补齐激活上下文（连接标识 / 创角初始化）。
     * <p>
     * 仅「已在内存但未在线」走这条 EventBus：Actor 已部署，不能从 Login 线程直写实例。
     * 冷部署（含创角）在 {@code deployVerticle} 前直写 {@code channelId} / {@code newRole}，
     * {@link #start()} 会按 {@code newRole} 触发 {@link #dealAfterCreateRole()}。
     */
    public Boolean applyActivateContext(org.playmore.common.internal.proto.PbActivateContext ctx) {
        if (ctx == null) {
            return Boolean.TRUE;
        }
        String chId = ctx.getChannelId();
        int gwId = ctx.getGatewayServerId();
        boolean isNewRole = ctx.getNewRole();

        boolean applied = false;
        if (chId != null && !chId.isEmpty()) {
            if (account == null) {
                account = new Account();
            }
            // 仅在当前未绑定连接时补绑（若已在线且连接不同，留给 RoleLoginHandler 执行顶号踢旧连接并重绑）
            if (account.getChannelId() == null) {
                account.setChannelId(new ChannelId(chId, gwId));
                applied = true;
            }
        }
        if (isNewRole && !newRole) {
            newRole = true;
            dealAfterCreateRole();
            applied = true;
        }
        if (applied) {
            log.info("PlayerActor 补齐激活上下文完成, roleId: {}, channelId: {}@{}, newRole: {}",
                    roleId, chId, gwId, isNewRole);
        }
        return Boolean.TRUE;
    }

    /**
     * 退出游戏时, 需要处理的逻辑
     */
    public void dealAfterLogOut() {
        registerOffline();
    }

    private long offlineRetainPriority() {
        return 0L;
    }

    private void registerOnline() {
        if (registeredOnline || !AppContext.isInitialized()) {
            return;
        }
        registeredOnline = AppContext.getBean(PlayerManagerComponent.class).markOnline(roleId);
    }

    private void registerOffline() {
        if (!registeredOnline) {
            return;
        }
        registeredOnline = false;
        AppContext.getBean(PlayerManagerComponent.class).markOffline(roleId, offlineRetainPriority());
    }

    public int getGatewayServerId() {
        if (account == null) {
            return -1;
        }
        ChannelId channelId = account.getChannelId();
        if (channelId == null) {
            return -1;
        }

        return channelId.gatewayServerId();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PlayerActor player = (PlayerActor) o;
        return roleId == player.roleId;
    }

    @Override
    public int hashCode() {
        return Objects.hash(roleId);
    }

    // ======================== 内存估算 ========================

    /**
     * 估算本 PlayerActor 的内存占用（字节）。
     */
    public long estimateMemoryBytes() {
        return 120L;
    }
}
