package org.playmore.game.rpc.handler.login;

import org.playmore.common.config.AppConfig;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.circuit.CircuitBreaker;
import org.playmore.api.config.AppContext;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.exception.GameError;
import org.playmore.api.exception.GameException;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.common.login.AccountCacheKeys;
import org.playmore.common.login.LoginCmd;
import org.playmore.common.crypto.HmacAuth;
import org.playmore.common.login.proto.BeginGameRq;
import org.playmore.common.login.proto.BeginGameRs;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.DisconnectReason;
import org.playmore.common.transport.proto.GatewayMessage;
import org.playmore.game.component.net.NetComponent;
import org.playmore.game.domain.db.dao.ServerConfig;
import org.playmore.game.domain.logic.shared.LoginAdmission;
import org.playmore.game.domain.logic.shared.PlayerManagerComponent;
import org.playmore.game.rpc.handler.BaseGatewayHandler;
import org.playmore.game.rpc.route.GameHandlerRoutes;
import org.playmore.game.server.login.AccountIdRoleCache;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 开始游戏 Handler（begingame）。
 * <p>
 * 在 {@code LoginActor} 单线程上下文执行（无 PlayerActor），完成登录的核心环节：
 * <ol>
 *   <li><b>校验 token</b>：读 Redis 公共缓存 {@code acc:token:{token}} → accountId，并与请求 accountId 比对</li>
 *   <li><b>校验区服</b>：请求 zoneId 必须等于本游戏服 serverId</li>
 *   <li><b>查 / 建角色</b>：按 accountId 查 {@code role} 集合；不存在则生成 playerId（含 zoneId）并落库</li>
 *   <li><b>部署 PlayerActor</b>：创角用刚插入的内存文档直接部署（跳过二次读库）；老号未在内存则
 *       {@code loadSnapshot} 后部署前直写连接上下文；仅「在内存但未在线」走 EventBus 补上下文</li>
 *   <li><b>回包</b>：返回 {@link BeginGameRs}（含 playerId / newRole）</li>
 * </ol>
 *
 * @author playmore
 */
@Log4j2
@CmdHandler(rqCmd = LoginCmd.BEGIN_GAME_RQ, rsCmd = LoginCmd.BEGIN_GAME_RS, route = GameHandlerRoutes.LOGIN)
public class BeginGameHandler extends BaseGatewayHandler<BeginGameRq, BeginGameRs> implements ActorIndependentRpcHandler {

    /**
     * 回包 GatewayMessage 中携带的 roleId（playerId）。
     * <p>登录场景无 PlayerActor，需子类显式设置，供网关绑定连接。</p>
     */
    private long responseRoleId;

    protected void setResponseRoleId(long responseRoleId) {
        this.responseRoleId = responseRoleId;
    }

    /**
     * 角色存档集合（与 PlayerActor 存档集合保持一致）
     */
    private static final String COLL_ROLE = "role";

    @Override
    protected BeginGameRs response(BeginGameRq rq) throws Exception {
        long accountId = rq.getAccountId();
        String token = rq.getToken();
        int zoneId = rq.getZoneId();

        // 0. 过载准入（T6c）：CRITICAL 时拒绝新玩家进入，把剩余算力留给已在线玩家。
        //    放在最前，避免为将被拒绝的请求做 Redis/Mongo 查询。
        //    注意：仅拒绝「新登录」，已在线玩家的存档/交易/登出链路永不降级。
        if (CircuitBreaker.shouldRejectNewPlayer()) {
            throw new GameException(GameError.SERVER_BUSY,
                    "服务器过载保护中，暂时拒绝新登录, level:", CircuitBreaker.level().name(),
                    "reason:", CircuitBreaker.reason());
        }

        // 0.5 网关可信确认态比对（安全审计 issue 6 关键防线）：
        //     RpcRequest.account_id 由网关在 CONFIRM 阶段 token 校验后注入，客户端不可伪造；
        //     与客户端自报 accountId 不一致即疑似冒充（用自己 token 建链 + 他人 token BeginGame），
        //     立即拒绝并 best-effort 关连接。放在 Redis 校验之前：零 IO 拦截且便于单测。
        //     trustedAccountId <= 0 表示网关未注入（Redis 未启用的本地调试兜底），跳过比对。
        long trustedAccountId = packet.getAccountId();
        if (trustedAccountId > 0 && trustedAccountId != accountId) {
            log.warn("begingame accountId 与网关确认态不匹配, 拒绝并关连接, trustedAccount: {}, reqAccount: {}, channelId: {}",
                    trustedAccountId, accountId, packet.getChannelId());
            disconnectMismatchedChannel();
            throw new GameException(GameError.TOKEN_ACCOUNT_MISMATCH,
                    "trustedAccount:", trustedAccountId, "reqAccount:", accountId);
        }

        RedisManagerComponent redis = AppContext.getBean(RedisManagerComponent.class);
        ServerConfig serverConfig = AppContext.getBean(ServerConfig.class);
        MongoManagerComponent mongo = AppContext.getBean(MongoManagerComponent.class);
        PlayerManagerComponent playerManager = AppContext.getBean(PlayerManagerComponent.class);

        // 1. 校验 token
        String accStr = PmFuture.await(redis.get(AccountCacheKeys.tokenKey(token)));
        if (accStr == null || accStr.isEmpty()) {
            // 安全消毒：完整 token 不入异常消息（会流入日志/OTel trace/错误回包），只记短指纹（审计 issue 3）
            throw new GameException(GameError.TOKEN_INVALID, "tokenFp:", HmacAuth.fingerprint(token));
        }
        if (Long.parseLong(accStr) != accountId) {
            throw new GameException(GameError.TOKEN_ACCOUNT_MISMATCH,
                    "tokenAccount:", accStr, "reqAccount:", accountId);
        }

        // 2. 校验区服
        if (zoneId != serverConfig.getServerId()) {
            throw new GameException(GameError.ZONE_MISMATCH,
                    "reqZone:", zoneId, "selfZone:", serverConfig.getServerId());
        }

        // 3. 查 / 建角色（异步加载缓存：老玩家重连命中零 IO；miss 在途去重 + 异步查库/创角，
        //    见 doc/refactor/43 §7）
        AccountIdRoleCache roleCache = AppContext.getBean(AccountIdRoleCache.class);
        AccountIdRoleCache.RoleResolve rr = PmFuture.await(roleCache.resolve(accountId));
        long playerId = rr.playerId();
        boolean newRole = rr.newRole();
        MongoClient client = mongo.getDefaultClient();

        // 4. 在线上限。已在线重连不占新槽；满了排队，超时拒绝。激活失败归还槽位。
        LoginAdmission.Permit permit = playerManager.admitLogin(playerId);
        if (permit == null) {
            throw new GameException(GameError.SERVER_BUSY, "在线人数已达上限, roleId:", playerId);
        }
        final Boolean active;
        try {
            try {
                active = PmFuture.await(playerManager.activate(
                                playerId, packet.getChannelId(), newRole, rr.seedDoc()),
                        activateTimeoutMs(), TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                // 带超时的 await 把 TimeoutException 以非受检方式抛出，这里按运行期类型接住。
                if (protectingCause(e) != null) {
                    return dataProtecting(playerId);
                }
                throw e;
            }
            if (!Boolean.TRUE.equals(active)) {
                throw new GameException(GameError.LOGIN_FAIL, "激活玩家失败, roleId:", playerId);
            }
            permit.commit();
        } finally {
            permit.close();
        }

        // 5. 更新最后登录时间（供 PlayerManager 预热查询使用）
        JsonObject loginUpdate = new JsonObject()
                .put("$set", new JsonObject().put("lastLoginTime", System.currentTimeMillis()));
        client.updateCollection(COLL_ROLE, new JsonObject().put("_id", playerId), loginUpdate)
                .onFailure(e -> log.warn("更新 lastLoginTime 失败, roleId: {}, error: {}", playerId, e.getMessage()));

        log.info("begingame 成功, accountId: {}, zoneId: {}, roleId: {}, newRole: {}",
                accountId, zoneId, playerId, newRole);

        // 回包携带 playerId，供网关将 roleId 绑定到连接
        setResponseRoleId(playerId);
        return BeginGameRs.newBuilder()
                .setCode(0)
                .setRoleId(playerId)
                .setNewRole(newRole)
                .setZoneId(zoneId)
                .build();
    }

    private static long activateTimeoutMs() {
        long timeoutMs = AppConfig.getLong("player.login.activate-timeout-ms", 8_000L);
        return timeoutMs < 1L ? 8_000L : timeoutMs;
    }

    /**
     * 回包体和网关 code 都带 9107，客户端能显示「数据保护中，请稍后」。
     * 准入槽在调用方的 finally 里归还；本方法返回后登录执行名额一并释放。
     */
    private BeginGameRs dataProtecting(long playerId) {
        rsCode = GameError.DATA_PROTECTING.getCode();
        log.warn("数据保护中，拒绝本次登录, roleId: {}", playerId);
        return BeginGameRs.newBuilder()
                .setCode(GameError.DATA_PROTECTING.getCode())
                .setRoleId(playerId)
                .build();
    }

    private static GameException protectingCause(Throwable error) {
        Throwable current = error;
        for (int depth = 0; current != null && depth < 8; depth++) {
            if (current instanceof GameException ge
                    && ge.getCode() == GameError.DATA_PROTECTING.getCode()) {
                return ge;
            }
            Throwable next = current.getCause();
            if (next == current) {
                return null;
            }
            current = next;
        }
        return null;
    }

    /**
     * best-effort 关闭确认态不匹配的连接。
     * <p>
     * BeginGame 阶段 roleId 尚未绑定，故以 roleId=0 发起断连；网关侧对未绑定
     * roleId 的连接允许按精确 channelId 关闭（channelId 为网关生成的 UUID，
     * 客户端不可伪造，且断连接口仅内部 gRPC 可达）。失败仅记日志，不影响拒绝结果。
     */
    private void disconnectMismatchedChannel() {
        try {
            NetComponent net = NetComponent.getInstance();
            if (net != null) {
                net.disconnectChannel(0, packet.getChannelId(),
                        DisconnectReason.DISCONNECT_REASON_AUTH_MISMATCH,
                        "accountId mismatch with gateway confirm state");
            }
        } catch (Exception e) {
            log.warn("认证不一致断连请求发送失败（不影响拒绝结果）, e: {}", e.getMessage());
        }
    }

    /**
     * 重写回包构建：使用显式设置的 {@link #responseRoleId}（无 PlayerActor 上下文）。
     */
    @Override
    protected GatewayMessage createResponse() {
        if (rsCode == 0) {
            return null;
        }
        GatewayMessage.Builder builder = GatewayMessage.newBuilder()
                .setChannelId(packet.getChannelId())
                .setRoleId(responseRoleId)
                .setCmdId(rsCmd)
                .setCode(rsCode);
        if (rsPb != null) {
            TransportBody.write(builder, rsPb);
        }
        return builder.build();
    }
}
