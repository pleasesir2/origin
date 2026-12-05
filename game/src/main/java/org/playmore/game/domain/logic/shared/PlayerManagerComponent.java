package org.playmore.game.domain.logic.shared;

import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.core.MultiMap;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.FindOptions;
import io.vertx.ext.mongo.UpdateOptions;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.actor.ActorActivator;
import org.playmore.api.actor.ActorActivatorRegistry;
import org.playmore.api.cache.multilevel.MultiLevelCache;
import org.playmore.api.cache.multilevel.TierSpec;
import org.playmore.api.config.AppContext;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.exception.GameError;
import org.playmore.api.exception.GameException;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.DeployVerticleOptions;
import org.playmore.api.verticle.db.MongoShardRouter;
import org.playmore.api.verticle.eventbus.event.impl.DatabaseEvent;
import org.playmore.api.verticle.eventbus.event.impl.EventBusEntry;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.api.verticle.msg.MongoOperateMsgBuilder;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.PlayerMetric;
import org.playmore.common.internal.proto.PbActivateContext;
import org.playmore.common.msg.ChannelId;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.util.CheckNull;
import org.playmore.common.util.VertxHolder;
import org.playmore.game.domain.logic.playerservice.PlayerActor;
import org.playmore.game.domain.logic.playerservice.role.Account;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 玩家管理器 —— player 域的活跃 Actor 索引、会话在线集合与按需激活器。
 * <p>
 * 缓存层由本类自己追加（驻留 / 按分保留 / LRU）。
 * 登录 {@link #markOnline} → {@code cache.pin}，登出 {@link #markOffline} → {@code cache.rank} + {@code unpin}。
 * {@link #onlineCount()} 读会话集合；{@link #size()} 读内存活跃数（含离线缓存）。
 *
 * @author playmore
 */
@Singleton
public class PlayerManagerComponent implements ComponentLifecycle, ActorActivator {

    private static final Logger log = LogManager.getLogger(PlayerManagerComponent.class);

    private static final String COLL_ROLE = "role";

    private final MultiLevelCache<Long, String> cache;
    private final Set<Long> onlineKeys = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean stopping = new AtomicBoolean(false);
    private final LoginAdmission loginAdmission;
    private final long activateTimeoutNanos;

    public PlayerManagerComponent() {
        this.loginAdmission = new LoginAdmission(
                Math.max(1, AppConfig.getInt("player.login.max-online", 10_000)),
                Math.max(0, AppConfig.getInt("player.login.max-queue", 1024)),
                Math.max(0L, AppConfig.getLong("player.login.queue-wait-ms", 3_000L)));
        long maxSize = Math.max(1L, AppConfig.getLong("player.cache.max-size", 20_000L));
        long expireSec = AppConfig.getLong("player.cache.expire-after-access-seconds", 1800L);
        boolean timed = !"permanent".equalsIgnoreCase(
                AppConfig.getString("player.cache.expire-policy", "timed"));
        long lruWeight = Math.max(1L, maxSize / 4);
        long rankWeight = Math.max(1L, maxSize - lruWeight);
        TierSpec<Long, String> rank = TierSpec.<Long, String>priority("rank").maxWeight(rankWeight);
        TierSpec<Long, String> lru = TierSpec.<Long, String>lru("lru").maxWeight(lruWeight);
        if (timed) {
            Duration idle = Duration.ofSeconds(expireSec);
            rank.expireAfterAccess(idle);
            lru.expireAfterAccess(idle);
        }
        long retireMs = AppConfig.getLong("player.cache.retire-timeout-ms", 5_000L);
        if (retireMs < 0L) {
            retireMs = 5_000L;
        }
        long retireBackgroundMs = AppConfig.getLong("player.cache.retire-background-retry-ms", 30_000L);
        if (retireBackgroundMs < 1L) {
            retireBackgroundMs = 30_000L;
        }
        long activateTimeoutMs = AppConfig.getLong("player.login.activate-timeout-ms", 8_000L);
        if (activateTimeoutMs < 1L) {
            activateTimeoutMs = 8_000L;
        }
        this.activateTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(activateTimeoutMs);
        this.cache = MultiLevelCache.<Long, String>builder()
                .name("player")
                .addTier(TierSpec.pinned("retain"))
                .addTier(rank)
                .addTier(lru)
                .loadTimeout(Duration.ofMillis(activateTimeoutMs))
                .loader(this::deployPlayer)
                .unloader(PlayerManagerComponent::undeployActor)
                .retireTimeout(Duration.ofMillis(retireMs))
                .retireBackgroundRetry(Duration.ofMillis(retireBackgroundMs))
                .evictionListener((key, deploymentId, cause) ->
                        log.info("活跃 player 被真淘汰, key: {}, cause: {}, 卸载 Actor: {}",
                                key, cause, deploymentId))
                .discardListener((key, deploymentId) -> {
                    log.warn("活跃 player 加载结果被丢弃（并发写入或超时迟到），卸载孤儿 Actor, key: {}, deploymentId: {}",
                            key, deploymentId);
                    return undeployActor(key, deploymentId);
                })
                .build();
        MetricsManager.gauge(PlayerMetric.ONLINE_COUNT, this, PlayerManagerComponent::onlineCount);
    }

    // ======================== ActorActivator 与按需加载部署 ========================

    @Override
    public Future<Boolean> ensureActive(String targetId, MultiMap hints) {
        final long roleId;
        try {
            roleId = Long.parseLong(targetId);
        } catch (NumberFormatException e) {
            log.warn("必达激活目标非法, domain: player, targetId: {}, error: {}", targetId, e.getMessage());
            return Future.succeededFuture(Boolean.FALSE);
        }
        return ensureActive(roleId, parseChannelId(hints));
    }

    /**
     * 确保玩家 Actor 处于活跃状态（命中刷 TTL；未命中走默认 loader 单飞加载部署）。
     */
    public Future<Boolean> ensureActive(long roleId) {
        return cache.get(roleId).map(Objects::nonNull);
    }

    /**
     * 确保玩家 Actor 处于活跃状态（携带可选连接标识）。
     */
    public Future<Boolean> ensureActive(long roleId, PbChannelId channelId) {
        return activate(roleId, channelId, false);
    }

    /**
     * begingame 专用：按连接标识与是否新建角色激活（部署）玩家 Actor。
     */
    public Future<Boolean> activate(long roleId, PbChannelId channelId, boolean newRole) {
        return activate(roleId, channelId, newRole, null);
    }

    /**
     * begingame 激活：{@code seedDoc} 非空时用创角刚插入的内存文档部署，跳过二次 {@code loadSnapshot}。
     * <p>
     * 上下文补齐规则：
     * <ul>
     *   <li>未在内存（含本请求赢得单飞加载）：部署前直写 {@code channelId} / {@code newRole}</li>
     *   <li>已在内存但未在线（离线缓存 / 复用他人在途加载）：EventBus
     *       {@link PlayerEvent#APPLY_ACTIVATE_CONTEXT}，Actor 已在跑，不能跨线程改实例</li>
     *   <li>已在线：不补（顶号重绑交给 RoleLogin）</li>
     * </ul>
     */
    public Future<Boolean> activate(long roleId, PbChannelId channelId, boolean newRole, JsonObject seedDoc) {
        boolean hasContext = hasChannel(channelId) || newRole;
        if (!hasContext) {
            return ensureActive(roleId);
        }
        if (isActive(roleId)) {
            if (isOnline(roleId)) {
                return ensureActive(roleId);
            }
            return ensureActive(roleId).compose(active -> {
                if (Boolean.TRUE.equals(active) && !cache.isPinned(roleId)) {
                    cache.pin(roleId);
                }
                return applyCachedActivateContext(active, roleId, channelId, newRole);
            });
        }
        AtomicBoolean ownedLoad = new AtomicBoolean(false);
        return cache.get(roleId, id -> {
            ownedLoad.set(true);
            return deployPlayer(id, channelId, newRole, seedDoc);
        }, true).compose(deploymentId -> {
            if (deploymentId == null) {
                return Future.succeededFuture(Boolean.FALSE);
            }
            if (!cache.isPinned(roleId)) {
                cache.pin(roleId);
            }
            if (ownedLoad.get() || isOnline(roleId)) {
                return Future.succeededFuture(Boolean.TRUE);
            }
            return applyCachedActivateContext(Boolean.TRUE, roleId, channelId, newRole);
        });
    }

    /**
     * 批量激活玩家（预热等系统场景）：每个玩家直接走 {@link #ensureActive(long)}
     * （已活跃零 IO 刷新 TTL，未命中经 {@code MultiLevelCache.get} 单飞查档部署）。
     */
    public Future<Integer> ensureActiveBatch(List<Long> roleIds) {
        if (roleIds == null || roleIds.isEmpty()) {
            return Future.succeededFuture(0);
        }
        List<Future<Boolean>> futures = new ArrayList<>(roleIds.size());
        for (Long roleId : roleIds) {
            futures.add(ensureActive(roleId));
        }
        return Future.all(futures).map(cf -> {
            int ready = 0;
            for (int i = 0; i < futures.size(); i++) {
                Future<Boolean> f = futures.get(i);
                if (f.succeeded() && Boolean.TRUE.equals(f.result())) {
                    ready++;
                } else if (f.failed()) {
                    log.warn("批量激活部署失败, roleId: {}, error: {}",
                            roleIds.get(i), f.cause().getMessage());
                }
            }
            return ready;
        });
    }

    private Future<Boolean> applyCachedActivateContext(Boolean active, long roleId,
                                                       PbChannelId channelId, boolean newRole) {
        if (!Boolean.TRUE.equals(active)) {
            return Future.succeededFuture(Boolean.FALSE);
        }
        PbActivateContext.Builder ctx = PbActivateContext.newBuilder().setNewRole(newRole);
        if (hasChannel(channelId)) {
            ctx.setChannelId(channelId.getChannelId())
                    .setGatewayServerId(channelId.getGatewayServerId());
        }
        // hints 必须为空：必达拦截器会再次 ensureActive，带上 channel 会重入本方法。
        Future<Boolean> requested = VertxUtil.futureRequestEventMustDeliver(
                PlayerEvent.APPLY_ACTIVATE_CONTEXT, String.valueOf(roleId), ctx.build(), null);
        if (!newRole) {
            return requested.recover(err -> {
                log.warn("补绑连接失败（不影响激活）, roleId: {}, error: {}", roleId, err.getMessage());
                return Future.succeededFuture(Boolean.TRUE);
            });
        }
        return requested.recover(err -> {
            log.error("创角激活上下文失败, roleId: {}, error: {}", roleId, err.getMessage());
            cache.remove(roleId);
            return Future.failedFuture(err);
        });
    }

    private Future<String> deployPlayer(Long roleId) {
        long deadlineNanos = resolveLoadDeadlineNanos(roleId);
        return replayThenLoad(roleId).compose(snapshot ->
                deployIfInTime(roleId, snapshot, null, false, deadlineNanos));
    }

    private Future<String> deployPlayer(Long roleId, PbChannelId channelId, boolean newRole, JsonObject seedDoc) {
        long deadlineNanos = resolveLoadDeadlineNanos(roleId);
        if (seedDoc != null) {
            return deployIfInTime(roleId, seedDoc, channelId, newRole, deadlineNanos);
        }
        return replayThenLoad(roleId).compose(snapshot ->
                deployIfInTime(roleId, snapshot, channelId, newRole, deadlineNanos));
    }

    private long resolveLoadDeadlineNanos(Long roleId) {
        long remaining = cache.remainingLoadNanos(roleId);
        if (remaining == Long.MAX_VALUE) {
            return System.nanoTime() + activateTimeoutNanos;
        }
        return System.nanoTime() + remaining;
    }

    /** 快照已经晚于统一激活截止时不再部署。部署发出之后若超时，由缓存丢弃回调卸载。 */
    private Future<String> deployIfInTime(Long roleId, JsonObject snapshot, PbChannelId channelId,
                                          boolean newRole, long deadlineNanos) {
        if (System.nanoTime() - deadlineNanos >= 0L || cache.remainingLoadNanos(roleId) <= 0L) {
            log.warn("激活截止已过，跳过部署, roleId: {}", roleId);
            return Future.failedFuture(new TimeoutException("player activate deadline exceeded, roleId=" + roleId));
        }
        return deployActor(roleId, snapshot, channelId, newRole);
    }

    /**
     * 加载存档之前先把该玩家的待回放增量写回 Mongo。
     * 写回失败或守卫打空时不加载，避免 {@code loadSnapshot} 先把 epoch 加一，后续守卫永远打空。
     */
    private Future<JsonObject> replayThenLoad(Long roleId) {
        PlayerDataBackupManager backup = PlayerDataBackupManager.getInstance();
        Future<PlayerDataBackupManager.ReplayStatus> replay = backup == null
                ? Future.succeededFuture(PlayerDataBackupManager.ReplayStatus.NONE)
                : backup.replayPendingAsync(roleId).recover(err -> {
                    log.warn("激活前待回放失败, roleId: {}, error: {}", roleId, err.toString());
                    return Future.succeededFuture(PlayerDataBackupManager.ReplayStatus.FAILED);
                });
        return replay.compose(status -> {
            if (status == PlayerDataBackupManager.ReplayStatus.GUARD_MISS
                    || status == PlayerDataBackupManager.ReplayStatus.FAILED
                    || status == PlayerDataBackupManager.ReplayStatus.IN_FLIGHT) {
                log.warn("激活前待回放未完成, roleId: {}, status: {}", roleId, status);
                return Future.failedFuture(new GameException(GameError.DATA_PROTECTING, "roleId:", roleId));
            }
            return loadSnapshot(roleId);
        });
    }

    private Future<String> deployActor(Long roleId, JsonObject snapshot, PbChannelId channelId, boolean newRole) {
        if (snapshot == null) {
            log.warn("激活失败, 存档缺失, domain: player, roleId: {}", roleId);
            return Future.succeededFuture(null);
        }
        Account account = new Account();
        if (hasChannel(channelId)) {
            account.setChannelId(new ChannelId(channelId.getChannelId(), channelId.getGatewayServerId()));
        }
        PlayerActor actor = new PlayerActor(roleId, account);
        actor.setInitDoc(snapshot);
        actor.setNewRole(newRole);
        if (newRole || account.getChannelId() != null) {
            log.info("PlayerActor 部署前直写激活上下文, roleId: {}, channelId: {}, newRole: {}",
                    roleId, account.getChannelId(), newRole);
        }
        return VertxHolder.vertx.deployVerticle(actor, new DeployVerticleOptions())
                .onSuccess(deploymentId -> log.info(
                        "Actor 激活部署完成, domain: player, roleId: {}, deploymentId: {}",
                        roleId, deploymentId));
    }

    private static boolean hasChannel(PbChannelId channelId) {
        return channelId != null && !channelId.getChannelId().isEmpty();
    }

    private static Future<JsonObject> loadSnapshot(Long roleId) {
        JsonObject query = new JsonObject().put("_id", roleId);
        JsonObject update = new JsonObject().put("$inc", new JsonObject().put("ownerEpoch", 1L));
        UpdateOptions options = new UpdateOptions().setReturningNewDocument(true);
        return AppContext.getBean(MongoManagerComponent.class)
                .getDefaultClient()
                .findOneAndUpdateWithOptions(COLL_ROLE, query, update, new FindOptions(), options);
    }

    private static PbChannelId parseChannelId(MultiMap hints) {
        if (hints == null) {
            return null;
        }
        String channelId = hints.get(VertxUtil.HEADER_CHANNEL_ID);
        if (channelId == null || channelId.isEmpty()) {
            return null;
        }
        PbChannelId.Builder builder = PbChannelId.newBuilder().setChannelId(channelId);
        String gatewayServerId = hints.get(VertxUtil.HEADER_GATEWAY_SERVER_ID);
        if (gatewayServerId != null && !gatewayServerId.isEmpty()) {
            try {
                builder.setGatewayServerId(Integer.parseInt(gatewayServerId));
            } catch (NumberFormatException e) {
                log.warn("hints 中 {} 非法: {}", VertxUtil.HEADER_GATEWAY_SERVER_ID, gatewayServerId);
            }
        }
        return builder.build();
    }

    // ======================== ComponentLifecycle ========================

    @Override
    public String name() {
        return "player-manager";
    }

    /**
     * 组件启动：注册必达激活 SPI（玩家预热后移到 {@link #onReady()} 服务就绪后后台执行）
     */
    @Override
    public void start() {
        stopping.set(false);
        // 注册必达投递 SPI：EventBus 出站拦截器按激活域查注册表调用本组件的 ensureActive。
        ActorActivatorRegistry.register(EventBusEntry.PLAYER_INTERNAL_EVENT, this);
        log.info("[start] PlayerActor 域激活器已注册（必达投递 → PlayerManagerComponent.ensureActive）");
        org.playmore.game.lock.GameLockNamespace.registerAll();

        log.info("[start] ==================== {} 组件启动完成====================", name());
    }

    /**
     * 服务就绪（所有组件 start + afterStart 完成、etcd 注册对外发布后）后台异步预热最近登录的活跃玩家。
     * <p>
     * 配置项：
     * <ul>
     *   <li>{@code player.preload.enabled} - 是否启用预热（默认 true）</li>
     *   <li>{@code player.preload.recent-days} - 预热最近 N 天登录的玩家（默认 0）</li>
     *   <li>{@code player.preload.batch-size} - 单批并发读库激活上限（默认 10，批次间串行推进）</li>
     *   <li>{@code player.preload.max-count} - 预热查询最大玩家数上限（默认 10000）</li>
     *   <li>{@code player.preload.query-timeout-seconds} - 预热查询超时秒数（默认 30）</li>
     *   <li>{@code player.preload.timeout-seconds} - 预热整体超时秒数（默认 60，超时只告警不抛异常）</li>
     * </ul>
     */
    @Override
    public void onReady() {
        preloadAsync();
    }

    private void preloadAsync() {
        boolean preloadEnabled = AppConfig.getBoolean("player.preload.enabled", true);
        if (!preloadEnabled) {
            log.info("[preload] 玩家预热已禁用，跳过");
            return;
        }

        int recentDays = AppConfig.getInt("player.preload.recent-days", 0);
        int batchSize = Math.max(1, AppConfig.getInt("player.preload.batch-size", 10));
        int maxCount = Math.max(1, AppConfig.getInt("player.preload.max-count", 10_000));
        long queryTimeoutSec = Math.max(1L, AppConfig.getLong("player.preload.query-timeout-seconds", 30L));
        long totalTimeoutSec = Math.max(1L, AppConfig.getLong("player.preload.timeout-seconds", 60L));

        log.info("[preload] 开始后台预热最近 {} 天登录的活跃玩家, batchSize: {}, maxCount: {}, timeout: {}s...",
                recentDays, batchSize, maxCount, totalTimeoutSec);

        long cutoffTime = System.currentTimeMillis() - recentDays * 24L * 60 * 60 * 1000;
        MongoManagerComponent mongoManager = AppContext.getBean(MongoManagerComponent.class);

        // 查询最近 N 天登录过的玩家 roleId 列表（仅投影 _id + 限制最大条数，减少网络与内存开销）
        JsonObject query = new JsonObject().put("lastLoginTime", new JsonObject().put("$gte", cutoffTime));
        JsonObject fields = new JsonObject().put("_id", 1);
        FindOptions findOptions = new FindOptions().setFields(fields).setLimit(maxCount);

        mongoManager.getDefaultClient()
                .findWithOptions(COLL_ROLE, query, findOptions)
                .timeout(queryTimeoutSec, TimeUnit.SECONDS)
                .onFailure(err -> {
                    log.warn("[preload] 预热查询最近登录玩家超时或失败（只告警不抛异常）, error: {}", err.getMessage());
                    MetricsManager.increment(PlayerMetric.PRELOAD_RESULT,
                            "status", err instanceof TimeoutException ? "query_timeout" : "query_failed");
                })
                .onSuccess(result -> {
                    if (CheckNull.isEmpty(result)) {
                        log.info("[preload] 无最近 {} 天登录的玩家，预热跳过", recentDays);
                        return;
                    }
                    List<Long> roleIds = new ArrayList<>(result.size());
                    for (JsonObject doc : result) {
                        Long id = doc.getLong("_id");
                        if (id != null) {
                            roleIds.add(id);
                        }
                    }
                    if (roleIds.isEmpty()) {
                        return;
                    }
                    List<List<Long>> batches = new ArrayList<>();
                    for (int i = 0; i < roleIds.size(); i += batchSize) {
                        batches.add(roleIds.subList(i, Math.min(i + batchSize, roleIds.size())));
                    }
                    log.info("[preload] 查询到 {} 名最近登录的玩家，分为 {} 批（每批最多 {} 人），按批串行后台执行",
                            roleIds.size(), batches.size(), batchSize);

                    long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(totalTimeoutSec);
                    preloadBatchSerially(batches, 0, roleIds.size(), deadlineNanos,
                            new AtomicInteger(0), new AtomicInteger(0));
                });
    }

    private void preloadBatchSerially(List<List<Long>> batches, int index, int totalPlayers,
                                      long deadlineNanos, AtomicInteger successCount, AtomicInteger failCount) {
        if (stopping.get()) {
            log.info("[preload] 服务正在停止，中止剩余预热批次 ({}/{})", index, batches.size());
            return;
        }
        if (index >= batches.size()) {
            log.info("[preload] 玩家预热完成, 成功: {}, 失败: {}, 总计: {}",
                    successCount.get(), failCount.get(), totalPlayers);
            MetricsManager.increment(PlayerMetric.PRELOAD_RESULT, "status", "completed");
            recordPreloadPlayers(successCount.get(), failCount.get());
            return;
        }
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            int skipped = 0;
            for (int i = index; i < batches.size(); i++) {
                skipped += batches.get(i).size();
            }
            log.warn("[preload] 玩家预热总耗时达到上限（只告警不抛异常）, 已完成批: {}/{}, 成功: {}, 失败: {}, 未执行跳过: {}",
                    index, batches.size(), successCount.get(), failCount.get(), skipped);
            MetricsManager.increment(PlayerMetric.PRELOAD_RESULT, "status", "timeout");
            recordPreloadPlayers(successCount.get(), failCount.get() + skipped);
            return;
        }

        List<Long> batch = batches.get(index);
        int batchNo = index + 1;
        int batchCount = batch.size();
        long batchTimeoutMs = Math.max(100L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));

        ensureActiveBatch(batch)
                .timeout(batchTimeoutMs, TimeUnit.MILLISECONDS)
                .onComplete(ar -> {
                    if (ar.succeeded()) {
                        int ready = ar.result();
                        successCount.addAndGet(ready);
                        failCount.addAndGet(batchCount - ready);
                        log.info("[preload] 预热第 {}/{} 批完成, 本批: {}, 累计成功: {}/{}",
                                batchNo, batches.size(), batchCount, successCount.get(), totalPlayers);
                    } else {
                        failCount.addAndGet(batchCount);
                        log.warn("[preload] 预热第 {}/{} 批超时或异常（只告警不抛异常）, size: {}, error: {}",
                                batchNo, batches.size(), batchCount, ar.cause().getMessage());
                    }
                    preloadBatchSerially(batches, index + 1, totalPlayers, deadlineNanos, successCount, failCount);
                });
    }

    /**
     * 组件停止：踢掉在线玩家并存档
     * <p>
     * 配置项：
     * <ul>
     *   <li>{@code player.shutdown.save-timeout-seconds} - 停服存档超时（默认 10 秒）</li>
     * </ul>
     */
    @Override
    public void beforeStop() {
        stopping.set(true);
        loginAdmission.close();
        cache.suspendEviction();
        int saveTimeout = Math.max(1, AppConfig.getInt("player.shutdown.save-timeout-seconds", 10));
        int activateTimeout = Math.max(1, AppConfig.getInt(
                "player.shutdown.activate-timeout-seconds", saveTimeout));
        log.info("[beforeStop] 开始停服存档，在线玩家数: {}, 内存活跃玩家数: {}, 在途加载: {}, 存档超时: {}s",
                onlineCount(), size(), cache.inFlightSize(), saveTimeout);
        boolean drained = cache.awaitInFlight(activateTimeout * 1000L);
        if (!drained) {
            log.warn("[beforeStop] 在途激活未在 {}s 内结束, 仍在途: {}", activateTimeout, cache.inFlightSize());
        }
        ShutdownSaveResult result = saveAllPlayersWithAck(saveTimeout);
        log.info("[beforeStop] 停服存档完成: {}", result);
    }

    @Override
    public void stop() {
        stopping.set(true);
        loginAdmission.close();
        ActorActivatorRegistry.unregister(EventBusEntry.PLAYER_INTERNAL_EVENT);
        for (Long roleId : new ArrayList<>(cache.keys())) {
            cache.remove(roleId);
        }
        int saveTimeout = Math.max(1, AppConfig.getInt("player.shutdown.save-timeout-seconds", 10));
        boolean retired = cache.awaitRetirements(saveTimeout * 1000L);
        if (!retired) {
            log.error("[stop] 退役屏障未全部成功, 未完成: {}", cache.retiringSize());
            MetricsManager.increment(PlayerMetric.SHUTDOWN_SAVE_PARTIAL_FAILURE);
        }
        onlineKeys.clear();
        cache.close();
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }

    // ======================== 会话在线 / 内存活跃 ========================

    /**
     * 标记在线：钉住缓存（永不淘汰）。幂等：重复调用不会累加 pin 计数。
     *
     * @return false = Actor 尚未部署或不在缓存中
     */
    public boolean markOnline(long roleId) {
        boolean alreadyPinned = cache.isPinned(roleId);
        if (!alreadyPinned && !cache.pin(roleId)) {
            log.warn("标记在线失败（Actor 未注册）, roleId: {}", roleId);
            return false;
        }
        if (onlineKeys.add(roleId)) {
            loginAdmission.onOnline(roleId);
        } else if (!alreadyPinned) {
            cache.unpin(roleId);
        }
        return true;
    }

    /**
     * 部署时为了挡住 LRU 提前钉住、但玩家还没进在线集合时，断线要解开这颗钉。
     * 已在线的玩家由 {@link #markOffline} 解钉，这里不再动。
     */
    public void unpinIfOffline(long roleId) {
        if (!onlineKeys.contains(roleId)) {
            cache.unpin(roleId);
            loginAdmission.cancelReservation(roleId);
        }
    }

    /**
     * 标记离线：写入保留分并解钉，节点回到 RANK 层参与淘汰。
     *
     * @return false = 此前未标记在线
     */
    public boolean markOffline(long roleId, long retainPriority) {
        if (!onlineKeys.remove(roleId)) {
            return false;
        }
        loginAdmission.onOffline();
        cache.rank(roleId, retainPriority);
        return cache.unpin(roleId);
    }

    /**
     * 登录准入。已在线不占新槽；未满占一个槽；满了按配置排队，超时或队列满返回 null。
     * 调用方在激活失败时 {@link LoginAdmission.Permit#close()}，成功时先 {@code commit}。
     */
    public LoginAdmission.Permit admitLogin(long roleId) {
        if (stopping.get()) {
            return null;
        }
        return loginAdmission.admit(roleId, isOnline(roleId));
    }

    /**
     * 玩家是否在线（已登录且未断开，不含仅驻留离线缓存的玩家；判断是否在内存请用 {@link #isActive(long)}）。
     */
    public boolean isOnline(long roleId) {
        return onlineKeys.contains(roleId);
    }

    /**
     * 玩家是否在内存（含离线缓存）。
     */
    public boolean isActive(long roleId) {
        return cache.peek(roleId) != null;
    }

    /**
     * 刷新玩家访问时间（向玩家发任何消息前调用，防止活跃玩家被误淘汰）。
     *
     * @return 该玩家是否在活跃缓存中
     */
    public boolean touch(long roleId) {
        return cache.getIfPresent(roleId) != null;
    }

    /**
     * 获取活跃玩家的 deploymentId（不刷新 TTL）。
     */
    public String getDeploymentId(long roleId) {
        return cache.peek(roleId);
    }

    /**
     * 在线玩家 ID 的实时视图（不含仅驻留离线缓存的玩家）。
     * <p>
     * 返回的是在线集合的不可变包装，不是拷贝。遍历期间能看到并发的上线与下线。
     */
    public Set<Long> getOnlineRoleIds() {
        return Collections.unmodifiableSet(onlineKeys);
    }

    /**
     * 在线玩家数（已登录且未下线，不含离线缓存）。
     */
    public int onlineCount() {
        return onlineKeys.size();
    }

    /**
     * 内存活跃玩家数（在线 + 离线缓存）。
     */
    public int size() {
        return cache.size();
    }

    /**
     * 停服 ACK 存档：通过 EventBus 逐个 request 每个活跃玩家，等待存档 ACK。
     */
    public ShutdownSaveResult saveAllPlayersWithAck(int timeoutSeconds) {
        return saveAllWithAck(timeoutSeconds, 2);
    }

    /**
     * 增强版停服 ACK 存档：支持重试机制和降级策略。
     */
    public ShutdownSaveResult saveAllPlayersWithAckEnhanced(int timeoutSeconds, int maxRetries) {
        return saveAllWithAck(timeoutSeconds, maxRetries);
    }

    private ShutdownSaveResult saveAllWithAck(int timeoutSeconds, int maxRetries) {
        Set<Long> actorIds = cache.keys();
        int total = actorIds.size();

        if (total == 0) {
            log.info("停服存档: 无活跃 player");
            MetricsManager.increment(PlayerMetric.SHUTDOWN_SAVE_RESULT, "status", "no_actors");
            return new ShutdownSaveResult(0, 0, 0);
        }

        log.info("停服存档开始, domain: player, 活跃数: {}, 最大重试次数: {}", total, maxRetries);
        MetricsManager.increment(PlayerMetric.SHUTDOWN_SAVE_ATTEMPT, total);

        Set<Long> actorsToRetry = ConcurrentHashMap.newKeySet();
        actorsToRetry.addAll(actorIds);
        Map<Long, Boolean> actorStatus = new ConcurrentHashMap<>();

        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            if (actorsToRetry.isEmpty()) {
                break;
            }

            log.info("停服存档第{}次尝试, domain: player, 待重试数: {}", attempt + 1, actorsToRetry.size());
            MetricsManager.increment(PlayerMetric.SHUTDOWN_SAVE_RETRY_ATTEMPT, actorsToRetry.size());

            Map<Long, Boolean> attemptResults = saveAllWithAckSingleAttempt(actorsToRetry, timeoutSeconds);
            attemptResults.forEach((id, success) -> {
                if (success != null) {
                    actorStatus.put(id, success);
                    if (success) {
                        actorsToRetry.remove(id);
                    }
                }
            });

            if (attempt < maxRetries && !actorsToRetry.isEmpty()) {
                long backoffMs = Math.min(1000L * (1L << attempt), 5000L);
                log.info("停服存档等待重试, domain: player, 延迟: {}ms, 剩余: {}", backoffMs, actorsToRetry.size());
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.warn("停服存档重试等待被中断");
                    break;
                }
            }
        }

        int finalSuccess = (int) actorStatus.values().stream().filter(Boolean.TRUE::equals).count();
        int finalFailed = (int) actorStatus.values().stream().filter(Boolean.FALSE::equals).count();
        int finalTimeout = total - finalSuccess - finalFailed;
        ShutdownSaveResult finalResult = new ShutdownSaveResult(finalSuccess, finalFailed, finalTimeout);

        recordSaveOutcome(finalResult);

        if (finalResult.timeout() > 0) {
            log.warn("停服存档最终结果有超时, domain: player, 结果: {}", finalResult);
            MetricsManager.increment(PlayerMetric.SHUTDOWN_SAVE_PARTIAL_FAILURE);
        } else if (finalResult.failed() > 0) {
            log.warn("停服存档最终结果有失败, domain: player, 结果: {}", finalResult);
        } else {
            log.info("停服存档全部成功完成, domain: player, 结果: {}", finalResult);
        }
        return finalResult;
    }

    private Map<Long, Boolean> saveAllWithAckSingleAttempt(Set<Long> actorIds, int timeoutSeconds) {
        int total = actorIds.size();
        Map<Long, Boolean> actorResults = new ConcurrentHashMap<>();
        if (total == 0) {
            return actorResults;
        }
        int window = Math.max(1, AppConfig.getInt("player.shutdown.save-concurrency", 256));
        Long[] ids = actorIds.toArray(new Long[0]);
        CountDownLatch latch = new CountDownLatch(total);
        AtomicInteger cursor = new AtomicInteger();
        int starters = Math.min(window, total);
        for (int i = 0; i < starters; i++) {
            launchSave(ids, cursor, latch, actorResults);
        }

        try {
            if (!latch.await(timeoutSeconds, TimeUnit.SECONDS)) {
                log.warn("停服存档超时, domain: player, 剩余未完成: {}", latch.getCount());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("停服存档被中断");
        }
        return actorResults;
    }

    /** 固定在飞窗口：完成一条再发下一条。同步完成走循环，避免 10 万层递归。 */
    private void launchSave(Long[] ids, AtomicInteger cursor, CountDownLatch latch,
                            Map<Long, Boolean> actorResults) {
        while (true) {
            int index = cursor.getAndIncrement();
            if (index >= ids.length) {
                return;
            }
            Long actorId = ids[index];
            final Future<Boolean> requested;
            try {
                requested = VertxUtil.<Boolean>futureRequestEvent(
                        PlayerEvent.SAVE_AND_ACK, "", String.valueOf(actorId));
            } catch (RuntimeException e) {
                actorResults.put(actorId, false);
                log.error("停服存档投递失败, domain: player, id: {}", actorId, e);
                latch.countDown();
                continue;
            }
            if (requested.isComplete()) {
                recordSave(actorId, requested, actorResults);
                latch.countDown();
                continue;
            }
            requested.onComplete(ar -> {
                recordSave(actorId, ar, actorResults);
                latch.countDown();
                launchSave(ids, cursor, latch, actorResults);
            });
            return;
        }
    }

    private static void recordSave(Long actorId, io.vertx.core.AsyncResult<?> ar, Map<Long, Boolean> actorResults) {
        if (ar.succeeded() && Boolean.TRUE.equals(ar.result())) {
            actorResults.put(actorId, true);
        } else {
            actorResults.put(actorId, false);
            log.error("停服存档失败, domain: player, id: {}, error: {}", actorId,
                    ar.failed() ? ar.cause() : "actor 返回失败");
        }
    }

    private static void recordSaveOutcome(ShutdownSaveResult result) {
        if (result.success() > 0) {
            MetricsManager.increment(PlayerMetric.SHUTDOWN_SAVE_RESULT, result.success(), "status", "success");
        }
        if (result.failed() > 0) {
            MetricsManager.increment(PlayerMetric.SHUTDOWN_SAVE_RESULT, result.failed(), "status", "failed");
        }
        if (result.timeout() > 0) {
            MetricsManager.increment(PlayerMetric.SHUTDOWN_SAVE_RESULT, result.timeout(), "status", "timeout");
        }
    }

    private static void recordPreloadPlayers(int success, int failed) {
        if (success > 0) {
            MetricsManager.increment(PlayerMetric.PRELOAD_PLAYERS, success, "result", "success");
        }
        if (failed > 0) {
            MetricsManager.increment(PlayerMetric.PRELOAD_PLAYERS, failed, "result", "failed");
        }
    }

    /**
     * 停服存档结果统计。
     */
    public record ShutdownSaveResult(int success, int failed, int timeout) {

        @Override
        public String toString() {
            return "成功=" + success() + ", 失败=" + failed() + ", 超时=" + timeout();
        }
    }

    // ======================== 淘汰回调 ========================

    /**
     * 异步卸载 PlayerActor（通过 deploymentId，不持有 Actor 引用，返回卸载完成 Future 供两阶段退役屏障等待）。
     * <p>卸载成功要求 {@code stop()} 里的存档或本地 WAL 已经收下数据。失败留给退役屏障重试，不会当成成功。</p>
     */
    private static Future<Void> undeployActor(Long roleId, String deploymentId) {
        if (VertxHolder.vertx == null || deploymentId == null) {
            return Future.succeededFuture();
        }
        try {
            return VertxHolder.vertx.undeploy(deploymentId)
                    .onSuccess(v -> log.info("PlayerActor 卸载成功, roleId: {}, deploymentId: {}", roleId, deploymentId))
                    .onFailure(err -> log.error("PlayerActor 卸载失败, roleId: {}, deploymentId: {}, error: {}",
                            roleId, deploymentId, err));
        } catch (Exception e) {
            log.error("PlayerActor 卸载异常, roleId: {}, deploymentId: {}", roleId, deploymentId, e);
            return Future.failedFuture(e);
        }
    }
}
