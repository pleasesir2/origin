package org.playmore.game.rpc.handler.ops;

import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.abs.BaseVoidHandler;
import org.playmore.common.circuit.CircuitCmd;
import org.playmore.common.framework.proto.InvalidateMuteNtf;
import org.playmore.game.domain.logic.playerservice.chat.ChatGuard;
import org.playmore.game.rpc.route.GameHandlerRoutes;

/**
 * @ClassName MutePlayerHandler
 * @Description: 类描述
 * @Author: Administrator
 * @CreateDate: 2026/9/6 14:15
 * @UpdateUser: 更新人
 * @UpdateDate: 2026/9/6 14:15
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
@Log4j2
@CmdHandler(rqCmd = CircuitCmd.INVALIDATE_MUTE_NTF, rsCmd = 0, route = GameHandlerRoutes.OPS)
public class MuteChatHandler extends BaseVoidHandler implements ActorIndependentRpcHandler {
    @Override
    protected void action() throws Throwable {
        log.info("Invalidating mute for role: {}", ((InvalidateMuteNtf) rqMessage()).getRoleId());
        AppContext.getBean(ChatGuard.class).invalidate(((InvalidateMuteNtf) rqMessage()).getRoleId());
    }
}
