package org.playmore.game.rpc.handler.login;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.exception.GameError;
import org.playmore.api.exception.GameException;
import org.playmore.api.util.VertxUtil;
import org.playmore.common.login.LoginCmd;
import org.playmore.common.login.proto.RoleLoginRq;
import org.playmore.common.login.proto.RoleLoginRs;
import org.playmore.common.msg.ChannelId;
import org.playmore.game.domain.logic.playerservice.PlayerActor;
import org.playmore.game.domain.logic.playerservice.chat.ChatFanoutIndex;
import org.playmore.game.rpc.handler.BaseGatewayHandler;

import static org.playmore.game.util.ChannelUtil.toChannelId;

/**
 * 角色登录 Handler（rolelogin）。
 * <p>
 * begingame 完成后 PlayerActor 已部署，本协议走常规 {@code roleId → PlayerActor} 路由，
 * 在 PlayerActor 单线程上下文执行：
 * <ol>
 *   <li><b>重绑连接</b>：用本次请求的 channelId 更新 Account（断线重连场景，确保后续推送走新连接）</li>
 *   <li><b>触发登录后逻辑</b>：{@link PlayerActor#dealAfterRoleLogin(boolean)}（各功能模块 dealAfterBeginGame）</li>
 *   <li><b>回包</b>：返回 {@link RoleLoginRs}（含服务器时间，供客户端校时）</li>
 * </ol>
 *
 * @author playmore
 */
@CmdHandler(rqCmd = LoginCmd.ROLE_LOGIN_RQ, rsCmd = LoginCmd.ROLE_LOGIN_RS)
public class RoleLoginHandler extends BaseGatewayHandler<RoleLoginRq, RoleLoginRs> {

    @Override
    public RoleLoginRs response(RoleLoginRq rq) throws Exception {
        PlayerActor actor = VertxUtil.actor();

        // 1. 用本次连接重绑 Account.channelId（断线重连安全），并做单角色顶号互踢：
        //    channelId 更替 = 同一角色在新连接登录（换设备/顶号/跨网关重连）。旧连接
        //    可能挂在另一网关进程上，若不物理关闭将双连接并存，旧连接仍可发业务消息。
        //    同账号重新登录的场景 token 已轮换，旧 token 无法再过网关 CONFIRM，
        //    无需账号维度处理（安全审计 issue 4）。
        if (actor.getAccount() != null) {
            ChannelId channelId = toChannelId(packet.getChannelId());
            ChannelId previous = actor.getAccount().getChannelId();
            if (previous != null && !previous.equals(channelId)) {
                actor.kickPreviousChannel(previous);
            }
            actor.getAccount().setChannelId(channelId);
        }

        // 2. 触发登录后逻辑
        actor.dealAfterRoleLogin(rq.getReconnect());

        // 3. 聊天频道索引注册（订阅语义收敛在 game）：世界 + 系统 + 联盟（如有），
        //    本地 ConcurrentHashMap 写入（清同 roleId 旧连接），零跨进程
        AppContext.getBean(ChatFanoutIndex.class).registerOnLogin(actor);

        return RoleLoginRs.newBuilder()
                .setCode(0)
                .setRoleId(actor.getRoleId())
                .setServerTime(System.currentTimeMillis())
                .build();
    }

}
