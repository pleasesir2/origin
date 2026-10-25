package org.playmore.account.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.UpdateOptions;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.constant.AccountConst;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.chat.ChatKeys;
import org.playmore.common.circuit.CircuitCmd;
import org.playmore.common.config.AppConfig;
import org.playmore.common.framework.proto.InvalidateMuteNtf;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.RpcGameServiceClient;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.ServerType;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * 聊天禁言 GM 管理服务（chat-mute 三级缓存：Mongo 权威层 + Redis 热投影 + game 内存缓存）。
 * <p>
 * GM 禁言/解禁入口（跑在 HTTP 虚拟线程上下文，{@code Future.await} 范式同
 * {@link ChatBlockAdminService}）。写路径三步：
 * <ol>
 *   <li><b>Mongo</b>（权威）：账号库 {@code chat_mute} 集合 upsert / 删除——
 *       Redis 重启丢数据后 game 侧可回源恢复；</li>
 *   <li><b>Redis 热投影</b>：写/删 mute key（与 chat 侧 guard Lua 兜底、game 侧
 *       ChatGuard 读路径共用同一布局，{@link ChatKeys#mute(long, boolean)}），
 *       TTL = 禁言剩余秒数，到期自动解除；同时清理负缓存标记；</li>
 *   <li><b>推送主动失效</b>：cast {@code InvalidateMuteNtf}（CircuitCmd.INVALIDATE_MUTE_NTF）
 *       让 game 立即失效本地内存缓存——尽力而为，失败由 game 内存 TTL 窗口（默认 15s）兜底。</li>
 * </ol>
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class ChatMuteAdminService {

    /**
     * 禁言记录集合（账号库；roleId 唯一）
     */
    public static final String COLL_CHAT_MUTE = "chat_mute";

    private final MongoManagerComponent mongoManager;
    private final RedisManagerComponent redis;
    private final RpcGameServiceClient gameService;

    @Inject
    public ChatMuteAdminService(MongoManagerComponent mongoManager,
                                RedisManagerComponent redis,
                                RpcGameServiceClient gameService) {
        this.mongoManager = mongoManager;
        this.redis = redis;
        this.gameService = gameService;
    }

    /**
     * GM 禁言。
     *
     * @param roleId          被禁言玩家
     * @param durationSeconds 禁言时长（秒，必须 &gt; 0）
     * @param reason          禁言原因（审计，可空）
     * @param operator        GM 账号名（审计）
     */
    public JsonObject mute(long roleId, long durationSeconds, String reason, String operator) {
        if (durationSeconds <= 0) {
            return new JsonObject().put("code", 400).put("message", "durationSeconds 必须 > 0");
        }
        long now = System.currentTimeMillis();
        long untilTs = now + durationSeconds * 1000;

        try {
            // 1. Mongo 权威层 upsert
            JsonObject query = new JsonObject().put("roleId", roleId);
            JsonObject update = new JsonObject().put("$set", new JsonObject()
                    .put("roleId", roleId)
                    .put("untilTs", untilTs)
                    .put("durationSeconds", durationSeconds)
                    .put("reason", reason == null ? "" : reason)
                    .put("operator", operator == null || operator.isBlank() ? "gm" : operator)
                    .put("updatedAt", now));
            PmFuture.await(mongoManager.getClient(AccountConst.ACCOUNT_DB)
                            .updateCollectionWithOptions(COLL_CHAT_MUTE, query, update,
                                    new UpdateOptions().setUpsert(true))
                            .timeout(5000, TimeUnit.MILLISECONDS));

            // 2. Redis 热投影（TTL = 禁言剩余秒数，到期自动解除）+ 清负缓存
            String muteKey = muteKey(roleId);
            PmFuture.await(redis.getApi().setex(muteKey, String.valueOf(durationSeconds), String.valueOf(untilTs))
                    .timeout(3000, TimeUnit.MILLISECONDS));
            redis.getApi().del(List.of(muteNegativeKey(roleId)));

            // 3. RPC 主动失效 game 内存缓存（尽力而为）
            invalidateGameCache(roleId, "mute");

            log.info("[gm-mute] roleId={} duration={}s untilTs={} reason={} operator={}",
                    roleId, durationSeconds, untilTs, reason, operator);
            return new JsonObject()
                    .put("code", 200)
                    .put("roleId", String.valueOf(roleId))
                    .put("untilTs", untilTs)
                    .put("durationSeconds", durationSeconds);
        } catch (Exception e) {
            log.error("[gm-mute] 禁言失败 roleId={} duration={}s", roleId, durationSeconds, e);
            return new JsonObject().put("code", 500).put("message", "禁言失败: " + e.getMessage());
        }
    }

    /**
     * GM 解除禁言。
     */
    public JsonObject unmute(long roleId, String operator) {
        try {
            // 1. Mongo 权威层删除
            JsonObject query = new JsonObject().put("roleId", roleId);
            PmFuture.await(mongoManager.getClient(AccountConst.ACCOUNT_DB)
                            .removeDocument(COLL_CHAT_MUTE, query)
                            .timeout(5000, TimeUnit.MILLISECONDS));

            // 2. Redis 热投影清理（mute + 负缓存一并）
            PmFuture.await(redis.getApi().del(List.of(muteKey(roleId), muteNegativeKey(roleId)))
                    .timeout(3000, TimeUnit.MILLISECONDS));

            // 3. RPC 主动失效 game 内存缓存（尽力而为）
            invalidateGameCache(roleId, "unmute");

            log.info("[gm-unmute] roleId={} operator={}", roleId, operator);
            return new JsonObject().put("code", 200).put("roleId", String.valueOf(roleId));
        } catch (Exception e) {
            log.error("[gm-unmute] 解禁失败 roleId={}", roleId, e);
            return new JsonObject().put("code", 500).put("message", "解禁失败: " + e.getMessage());
        }
    }

    /**
     * 查询禁言状态（Mongo 权威 + Redis 投影对照，排障用）。
     */
    public JsonObject query(long roleId) {
        try {
            JsonObject doc = PmFuture.await(mongoManager.getClient(AccountConst.ACCOUNT_DB)
                            .findOne(COLL_CHAT_MUTE, new JsonObject().put("roleId", roleId),
                                    new JsonObject().put("_id", false))
                            .timeout(5000, TimeUnit.MILLISECONDS));
            var redisResp = PmFuture.await(redis.getApi().get(muteKey(roleId)).timeout(3000, TimeUnit.MILLISECONDS));
            return new JsonObject()
                    .put("code", 200)
                    .put("roleId", String.valueOf(roleId))
                    .put("mongo", doc)
                    .put("redisMute", redisResp == null ? null : redisResp.toString());
        } catch (Exception e) {
            log.error("[gm-mute-query] 查询失败 roleId={}", roleId, e);
            return new JsonObject().put("code", 500).put("message", "查询失败: " + e.getMessage());
        }
    }

    /**
     * RPC 主动失效 game 内存缓存：cast 尽力而为，失败仅告警（内存 TTL 窗口兜底）。
     */
    private void invalidateGameCache(long roleId, String op) {
        try {
            RpcRequest.Builder builder = RpcRequest.newBuilder()
                    .setCmdId(CircuitCmd.INVALIDATE_MUTE_NTF)
                    .setRouteMeta(RpcRoutes.direct(ServerType.GAME, 1).toProto());
            TransportBody.write(builder, InvalidateMuteNtf.newBuilder().setRoleId(roleId).setOp(op).build());
            gameService.cast(builder.build())
                    .onFailure(ar -> log.warn("[gm-mute] game 内存缓存失效 cast 失败（TTL 窗口兜底）: "
                            + "roleId={}, op={}", roleId, op, ar));
        } catch (Exception e) {
            log.warn("[gm-mute] game 内存缓存失效 cast 异常（TTL 窗口兜底）: roleId={}, op={}",
                    roleId, op, e);
        }
    }

    /**
     * 禁言 key：与 game/chat 两侧共用同一布局（cell 开关全服必须同值，doc/49 D6）
     */
    private static String muteKey(long roleId) {
        return ChatKeys.mute(roleId, AppConfig.getBoolean("chat.cell.enabled", true));
    }

    /**
     * 禁言负缓存标记 key（game 侧 Mongo 回源后写入，GM 操作时一并清理）
     */
    private static String muteNegativeKey(long roleId) {
        return ChatKeys.muteNegativeMark(roleId, AppConfig.getBoolean("chat.cell.enabled", true));
    }
}
