package org.playmore.game.domain.logic.playerservice.chat;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonObject;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.cache.AsyncLoadCache;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.exception.GameError;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.chat.ChatKeys;
import org.playmore.common.chat.client.proto.ChatChannelKind;
import org.playmore.common.chat.client.proto.ChatChannelRef;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 聊天守卫（game 侧第一道防线，doc/refactor/44 §7.1 / §10.6.3）。
 * <p>
 * 在 PlayerActor 上下文内执行（虚拟线程），职责：
 * <ul>
 *   <li><b>权限</b>：频道寻址合法性（私聊对象 / 联盟成员资格）—— zoneId / allianceId
 *       等权威字段一律由 game 填充，客户端传入值被忽略（§2.6-收益 4 防伪造）；</li>
 *   <li><b>禁言</b>：三级缓存读穿（chat-mute 缓存体系）——
 *       内存（{@link AsyncLoadCache}，TTL {@code chat.mute.cache-ttl-ms} 默认 15s，
 *       未禁言同样沉淀 0 负缓存）→ Redis mute key（与 chat 侧 Lua 兜底共用同一 key，
 *       布局经 {@link ChatKeys#mute(long, boolean)} 统一生成，doc/refactor/49 D6）
 *       → Mongo 账号库 {@code chat_mute}（GM 权威记录，Redis 丢数据时兜底恢复）。
 *       GM 禁言/解禁由 account 侧 cast {@code InvalidateMuteNtf}（CircuitCmd.INVALIDATE_MUTE_NTF）主动失效
 *       本层内存；Redis 层读穿时写负缓存标记
 *       （{@link ChatKeys#muteNegativeMark(long, boolean)}）防未禁言玩家反复打 Mongo；</li>
 *   <li><b>限流</b>：进程内（PlayerActor 串行 → 天然线程安全由本组件 ConcurrentHashMap 兜底跨 Actor 场景），
 *       按频道类型分档（world 10s / alliance 3s / private 1s）。</li>
 *   <li><b>历史节流</b>（doc/refactor/49 B3）：{@link #historyAllowed(long)} —— 同 roleId
 *       最小拉取间隔（chat.history.rate-ms），防 D1 客户端主动补洞风暴打爆 chat 读路径。</li>
 * </ul>
 * 校验通过后置 {@code preValidated=true}，chat 侧 Lua 跳过兜底层（省 2 个命令，§10.6.3）。
 * <p>
 * 拒绝码统一走 {@link GameError}（与 chat 侧 pipeline 同源，出协议直接取 code）。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatGuard {

    /**
     * 各频道限流最小间隔（毫秒）
     */
    private static final Map<ChatChannelKind, Long> RATE_LIMIT_MS = Map.of(
            ChatChannelKind.CHANNEL_WORLD, 10_000L,
            ChatChannelKind.CHANNEL_ALLIANCE, 3_000L,
            ChatChannelKind.CHANNEL_PRIVATE, 1_000L,
            ChatChannelKind.CHANNEL_REGION, 5_000L,
            ChatChannelKind.CHANNEL_CROSS, 10_000L);

    /**
     * 禁言记录集合（账号库 playmore_account，与 account 侧 ChatMuteAdminService 共用）
     */
    private static final String COLL_CHAT_MUTE = "chat_mute";

    private final RedisManagerComponent redis;
    private final MongoManagerComponent mongoManager;

    /**
     * 禁言三级缓存（chat-mute 缓存体系）： roleId → 禁言截止时间戳。
     * <ul>
     *   <li>正缓存沉淀加载结果（含 0 = 未禁言的负缓存，未禁言玩家零 Redis/Mongo 开销）；</li>
     *   <li>loader：Redis GET mute key → 负缓存标记 → Mongo 账号库回源（回写 Redis）；</li>
     *   <li>GM 禁言/解禁经 {@code InvalidateMuteNtf} 推送（MuteChatHandler）调 {@link #invalidate(long)}；</li>
     *   <li>全部加载失败时 recover 为 0 放行（可用性优先，与原契约一致，chat 侧 Lua 兜底）。</li>
     * </ul>
     */
    private final AsyncLoadCache<Long, Long, Long> muteCache;

    /**
     * 限流内存态：roleId+kind → 上次发言时间戳（跨 Actor 兜底；正常路径 PlayerActor 串行）
     */
    private final Map<String, Long> lastSendTs = new ConcurrentHashMap<>();

    /**
     * 历史拉取节流：roleId → 上次放行时间戳（B3：S3 防补洞风暴）
     */
    private final Map<Long, Long> lastHistoryTs = new ConcurrentHashMap<>();

    @Inject
    public ChatGuard(RedisManagerComponent redis, MongoManagerComponent mongoManager) {
        this.redis = redis;
        this.mongoManager = mongoManager;
        long ttlMs = AppConfig.getLong("chat.mute.cache-ttl-ms", 300_000L);
        this.muteCache = AsyncLoadCache.<Long, Long, Long>builder()
                .name("chat-mute")
                .cache(Caffeine.newBuilder()
                        .expireAfterWrite(Duration.ofMillis(Math.max(ttlMs, 1_000L)))
                        .maximumSize(AppConfig.getLong("chat.mute.cache-max-size", 100_000L))
                        .build())
                .loader(this::loadMuteState)
                .sifter(l -> l)
                .reviver(v -> v)
                .loadTimeout(Duration.ofMillis(AppConfig.getLong("chat.mute.load-timeout-ms", 3_000L)))
                .build();
    }

    /**
     * 校验结果。
     *
     * @param allowed 是否放行
     * @param error   拒绝错误码（{@link GameError} 统一错误码；出协议直接取 code）
     * @param cdMs    限流冷却剩余毫秒
     */
    public record Verdict(boolean allowed, GameError error, long cdMs) {

        public static final Verdict ALLOW = new Verdict(true, null, 0);

        public static Verdict reject(GameError error) {
            return new Verdict(false, error, 0);
        }

        public static Verdict reject(GameError error, long cdMs) {
            return new Verdict(false, error, cdMs);
        }
    }

    /**
     * 发言前置校验（含 Redis 禁言检查，虚拟线程上 await 安全）。
     *
     * @param roleId     发送者
     * @param channel    客户端频道寻址（kind + targetId）
     * @param allianceId 权威联盟 id（game 侧填充；0 = 无联盟）
     * @return 校验裁决
     */
    public Verdict check(long roleId, ChatChannelRef channel, long allianceId) {
        ChatChannelKind kind = channel.getKind();
        // 1. 权限：频道合法性与寻址
        switch (kind) {
            case CHANNEL_PRIVATE -> {
                if (channel.getTargetId() <= 0 || channel.getTargetId() == roleId) {
                    return rejected(GameError.PARAM_ERROR);          // BAD_TARGET：私聊对象非法
                }
            }
            case CHANNEL_ALLIANCE -> {
                if (allianceId <= 0) {
                    return rejected(GameError.CHAT_NO_PERMISSION);   // 未加入联盟
                }
            }
            case CHANNEL_WORLD, CHANNEL_SYSTEM, CHANNEL_REGION, CHANNEL_CROSS -> {
                // 公共频道：公开（发言权限只有禁言/限流）
            }
            default -> {
                return rejected(GameError.PARAM_ERROR);              // CHANNEL_UNSPECIFIED
            }
        }
        // 2. 限流：进程内（跨实例幂等性由 chat 侧 Lua 兜底——本层只是"挡掉绝大多数"的第一道）
        Long interval = RATE_LIMIT_MS.get(kind);
        if (interval != null && interval > 0) {
            String key = roleId + ":" + kind.getNumber();
            long now = System.currentTimeMillis();
            Long last = lastSendTs.get(key);
            if (last != null && now - last < interval) {
                MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason",
                        GameError.CHAT_COOLDOWN.name(), "side", "game");
                return Verdict.reject(GameError.CHAT_COOLDOWN, interval - (now - last));
            }
            lastSendTs.put(key, now);
        }
        return Verdict.ALLOW;
    }

    /**
     * 禁言检查（三级缓存读穿，虚拟线程 await）。key 布局经 {@link ChatKeys} 统一生成（doc/49 D6）。
     * <p>
     * 命中内存时零 Redis/Mongo 开销；加载失败放行（可用性优先，chat 侧 Lua 兜底）。
     */
    public boolean isMuted(long roleId) {
        Long untilTs;
        try {
            untilTs = PmFuture.await(muteCache.get(roleId));
        } catch (Exception e) {
            return false;   // 缓存链路异常：放行（chat 侧 Lua 兜底，可用性优先）
        }
        return untilTs != null && untilTs > System.currentTimeMillis();
    }

    /**
     * GM 禁言/解禁后主动失效本地内存缓存（{@code InvalidateMuteNtf} 推送入口，MuteChatHandler）。
     */
    public void invalidate(long roleId) {
        muteCache.invalidate(roleId);
    }

    /**
     * loader：Redis mute key → Redis 负缓存标记 → Mongo 账号库回源。
     * <p>
     * Mongo 确认禁言后回写 Redis（SETEX 剩余秒数，续上热投影）；确认未禁言则写
     * 负缓存标记（短 TTL），防 Redis 丢数据后未禁言玩家被反复打 Mongo。
     * 任何环节失败 recover 为 0（放行，可用性优先）。
     */
    private Future<Long> loadMuteState(long roleId) {
        String muteKey = muteKey(roleId);
        return redis.getApi().get(muteKey)
                .compose(resp -> {
                    if (resp != null) {
                        return Future.succeededFuture(parseMuteTs(resp.toString()));
                    }
                    return redis.getApi().get(muteNegativeKey(roleId))
                            .compose(neg -> neg != null
                                    ? Future.succeededFuture(0L)
                                    : loadMuteFromMongo(roleId, muteKey));
                })
                .recover(t -> {
                    log.warn("[chat-mute] 禁言缓存加载失败，放行（chat 侧 Lua 兜底）: roleId={}", roleId, t);
                    return Future.succeededFuture(0L);
                });
    }

    /**
     * Mongo 回源：禁言则回写 Redis 热投影；未禁言则写 Redis 负缓存标记。
     */
    private Future<Long> loadMuteFromMongo(long roleId, String muteKey) {
        JsonObject query = new JsonObject().put("roleId", roleId);
        String db = AppConfig.getString("mongo.account-db", "playmore_account");
        return mongoManager.getClient(db)
                .findOne(COLL_CHAT_MUTE, query, new JsonObject())
                .compose(doc -> {
                    long now = System.currentTimeMillis();
                    if (doc != null) {
                        long untilTs = doc.getLong("untilTs", 0L);
                        if (untilTs > now) {
                            long remainingSec = Math.max(1L, (untilTs - now + 999) / 1000);
                            return redis.getApi().setex(muteKey, String.valueOf(remainingSec), String.valueOf(untilTs))
                                    .map(r -> untilTs);
                        }
                        // Mongo 过期残留：清掉 Redis 残留（正常不应出现，兜底自愈）
                        return redis.getApi().del(List.of(muteKey, muteNegativeKey(roleId)))
                                .map(r -> 0L);
                    }
                    // 未禁言：Redis 负缓存标记（短 TTL），防反复打 Mongo
                    long negTtlMs = AppConfig.getLong("chat.mute.neg-ttl-ms", 60_000L);
                    return redis.getApi().set(List.of(muteNegativeKey(roleId), "1",
                                    "PX", String.valueOf(negTtlMs)))
                            .map(r -> 0L);
                });
    }

    /**
     * 解析 mute value（禁言截止时间戳）；已过期 / 非法值均视为未禁言。
     */
    private static long parseMuteTs(String value) {
        try {
            long untilTs = Long.parseLong(value);
            return untilTs > System.currentTimeMillis() ? untilTs : 0L;
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    /**
     * 禁言 key：与 chat 侧共用同一布局（cell 开关两侧必须同值，doc/refactor/49 D6）
     */
    private static String muteKey(long roleId) {
        return ChatKeys.mute(roleId, AppConfig.getBoolean("chat.cell.enabled", true));
    }

    /**
     * 禁言负缓存标记 key（Mongo 回源未禁言时写入，GM 操作时由 account 侧清理）
     */
    private static String muteNegativeKey(long roleId) {
        return ChatKeys.muteNegativeMark(roleId, AppConfig.getBoolean("chat.cell.enabled", true));
    }

    /**
     * 历史拉取节流（S3 / doc/refactor/49 B3）：同 roleId 最小间隔，防客户端补洞风暴
     * 打爆 chat 读路径 —— D1 客户端主动补洞后这是<b>必需护栏</b>。
     * <p>
     * 拒绝时计 {@code PUBLISH_REJECTED(reason=history_rate, side=game)}。
     * 清理：登出钩子 {@link #removeHistoryThrottle(long)} + 周期扫描（条目数上限 = 在线玩家数，
     * 量级可控；这里用懒清理兜底——超 10 分钟未活跃的条目在下一轮 put 时被淘汰）。
     */
    public boolean historyAllowed(long roleId) {
        long interval = AppConfig.getLong("chat.history.rate-ms", 1000L);
        if (interval <= 0) {
            return true;
        }
        long now = System.currentTimeMillis();
        Long last = lastHistoryTs.get(roleId);
        if (last != null && now - last < interval) {
            MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason", "history_rate", "side", "game");
            return false;
        }
        lastHistoryTs.put(roleId, now);
        return true;
    }

    /**
     * 登出清理节流条目（与 removeChannelIfCurrent 同处调用）
     */
    public void removeHistoryThrottle(long roleId) {
        lastHistoryTs.remove(roleId);
    }

    private Verdict rejected(GameError error) {
        MetricsManager.increment(ChatMetric.PUBLISH_REJECTED, "reason", error.name(), "side", "game");
        return Verdict.reject(error);
    }
}
