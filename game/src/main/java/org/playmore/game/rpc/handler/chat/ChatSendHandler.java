package org.playmore.game.rpc.handler.chat;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.exception.GameError;
import org.playmore.api.util.VertxUtil;
import org.playmore.common.chat.ChatCmd;
import org.playmore.common.chat.client.proto.ChatSendRq;
import org.playmore.common.chat.client.proto.ChatSendRs;
import org.playmore.common.transport.proto.ChatSenderContext;
import org.playmore.game.domain.db.dao.ServerConfig;
import org.playmore.game.domain.logic.playerservice.PlayerActor;
import org.playmore.game.domain.logic.playerservice.chat.ChatClient;
import org.playmore.game.domain.logic.playerservice.chat.ChatGuard;
import org.playmore.game.rpc.handler.BaseGatewayHandler;

/**
 * 聊天发言（chatsend）—— game 转发层入口（doc/refactor/44 §2.6 / §13.1）。
 * <p>
 * 在 PlayerActor 上下文执行（虚拟线程）：
 * <ol>
 *   <li>组装发送者上下文（昵称/头像/阵营快照——历史消息显示<b>发言当时</b>的名字，§5.6）；</li>
 *   <li>ChatGuard 内存校验（权限 / 限流；禁言查 Redis）；</li>
 *   <li>ChatClient 转发 chat（硬超时 1.2s，R16）；</li>
 *   <li>回包只含 mid/uid——完整消息由推送通道（ChatMsgNtf）或客户端 uid 对齐本地回显补全（D17）。</li>
 * </ol>
 * WORLD 的 zoneId / ALLIANCE 的 allianceId 一律由本 handler 权威填充（客户端传值被忽略，防伪造）。
 *
 * @author playmore
 */
@CmdHandler(rqCmd = ChatCmd.CHAT_SEND_RQ, rsCmd = ChatCmd.CHAT_SEND_RS)
public class ChatSendHandler extends BaseGatewayHandler<ChatSendRq, ChatSendRs> {

    @Override
    public ChatSendRs response(ChatSendRq rq) throws Exception {
        PlayerActor actor = VertxUtil.actor();
        ChatGuard guard = AppContext.getBean(ChatGuard.class);
        ChatClient client = AppContext.getBean(ChatClient.class);
        int zoneId = AppContext.getBean(ServerConfig.class).getServerId();
        // 当前无联盟业务（评审#7 确认暂不处理：通用频道模型已支持 ALLIANCE，
        // 真实接入依赖联盟成员关系数据源，属独立业务立项；接入点 = 本行 + ChatGuard.check 的 allianceId 参数）
        long allianceId = 0L;

        // 1. 禁言（Redis）+ 前置校验（权限/限流，内存）
        if (guard.isMuted(actor.getRoleId())) {
            return ChatSendRs.newBuilder().setCode(GameError.CHAT_FORBIDDEN.getCode()).build();
        }
        ChatGuard.Verdict verdict = guard.check(actor.getRoleId(), rq.getChannel(), allianceId);
        if (!verdict.allowed()) {
            return ChatSendRs.newBuilder()
                    .setCode(verdict.error().getCode())
                    .setCdMs(verdict.cdMs())
                    .build();
        }

        String nick = "玩家·" + (actor.getRoleId() % 10000);
        ChatSenderContext sender = ChatSenderContext.newBuilder()
                .setRoleId(actor.getRoleId())
                .setName(nick)
                .setPortrait("0")
                .setFrame(0)
                .setCamp(0)
                .setLevel(0)
                .setAllianceId(allianceId)
                .setAllianceTag("")
                .setZoneId(zoneId)
                .setGm(false)
                .build();

        // 3. 转发 chat（preValidated=true：Lua 跳过兜底层）
        return client.send(sender, rq, zoneId, allianceId, true);
    }
}
