package org.playmore.game.rpc.handler.chat;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.exception.GameError;
import org.playmore.api.util.VertxUtil;
import org.playmore.common.chat.ChatCmd;
import org.playmore.common.chat.client.proto.ChatBlockRq;
import org.playmore.common.chat.client.proto.ChatBlockRs;
import org.playmore.game.domain.logic.playerservice.PlayerActor;
import org.playmore.game.domain.logic.playerservice.chat.ChatBlockRateLimiter;
import org.playmore.game.domain.logic.playerservice.chat.ChatClient;
import org.playmore.game.rpc.handler.BaseGatewayHandler;

/**
 * 私聊拉黑 / 解除（docs/refactor/45 §8.2）——在 PlayerActor 虚拟线程执行，天然串行。
 * <p>
 * 职责边界：① roleId 取自 Actor（客户端伪造不了）；② 自我拉黑与 op 合法性校验；
 * ③ 内存限流（防刷 Mongo）；④ 转发 chat（硬超时）。<b>game 不缓存黑名单</b>（§D6）。
 *
 * @author playmore
 */
@CmdHandler(rqCmd = ChatCmd.CHAT_BLOCK_RQ, rsCmd = ChatCmd.CHAT_BLOCK_RS)
public class ChatBlockHandler extends BaseGatewayHandler<ChatBlockRq, ChatBlockRs> {

    private static final int OP_CLEAR = 3;

    @Override
    public ChatBlockRs response(ChatBlockRq rq) throws Exception {
        PlayerActor actor = VertxUtil.actor();
        long roleId = actor.getRoleId();
        long target = rq.getTargetRoleId();
        int op = rq.getOp();
        // 1. 参数校验（早于任何 IO）
        if (op < 1 || op > OP_CLEAR || (op != OP_CLEAR && (target <= 0 || target == roleId))) {
            return ChatBlockRs.newBuilder()
                    .setCode(GameError.CHAT_BLOCK_TARGET_INVALID.getCode())
                    .setOp(op).setTargetRoleId(target).build();
        }
        // 2. 内存限流（零 IO，防刷）
        if (!AppContext.getBean(ChatBlockRateLimiter.class).tryAcquire(roleId)) {
            return ChatBlockRs.newBuilder()
                    .setCode(GameError.CHAT_BLOCK_RATE_LIMIT.getCode())
                    .setOp(op).setTargetRoleId(target).build();
        }
        // 3. 转发 chat
        return AppContext.getBean(ChatClient.class)
                .block(roleId, target, op, rq.getTargetName());
    }
}
