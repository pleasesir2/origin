package org.playmore.game.rpc.handler.chat;

import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.exception.GameError;
import org.playmore.api.util.VertxUtil;
import org.playmore.common.chat.ChatCmd;
import org.playmore.common.chat.client.proto.ChatHistoryRq;
import org.playmore.common.chat.client.proto.ChatHistoryRs;
import org.playmore.game.domain.db.dao.ServerConfig;
import org.playmore.game.domain.logic.playerservice.PlayerActor;
import org.playmore.game.domain.logic.playerservice.chat.ChatClient;
import org.playmore.game.domain.logic.playerservice.chat.ChatGuard;
import org.playmore.game.rpc.handler.BaseGatewayHandler;

/**
 * 聊天历史拉取（chathistory，doc/refactor/44 §13.1）。
 * <p>
 * 读路径：chat 侧 热态 Stream（XREVRANGE）→ Mongo 回落（§7.2）。
 * 游标语义：{@code sinceMid=0} 取最近一页；{@code >0} 取增量（mid &gt; sinceMid，升序）。
 * <p>
 * <b>S3 节流（doc/refactor/49 B3）</b>：D1 客户端缺口检测会主动补洞拉历史 ——
 * {@link ChatGuard#historyAllowed(long)}（chat.history.rate-ms，默认 1s）是必需护栏，
 * 超频直接回 {@link GameError#CHAT_COOLDOWN}（客户端 gap detector 自带 1s 节流，正常
 * 补洞不受影响；此护栏挡的是异常客户端 / 攻击）。
 * <p>
 * <b>limit 下限 20（doc/refactor/49 §5.3）</b>：gap detector 一次补洞窗口内可能丢多条，
 * 单条拉取会放大往返次数。
 *
 * @author playmore
 */
@CmdHandler(rqCmd = ChatCmd.CHAT_HISTORY_RQ, rsCmd = ChatCmd.CHAT_HISTORY_RS)
public class ChatHistoryHandler extends BaseGatewayHandler<ChatHistoryRq, ChatHistoryRs> {

    @Override
    public ChatHistoryRs response(ChatHistoryRq rq) throws Exception {
        PlayerActor actor = (PlayerActor) VertxUtil.actor();
        // S3 节流：同 roleId 最小拉取间隔（防补洞风暴；超频回 CHAT_COOLDOWN 可重试语义）
        if (!AppContext.getBean(ChatGuard.class).historyAllowed(actor.getRoleId())) {
            return ChatHistoryRs.newBuilder()
                    .setCode(GameError.CHAT_COOLDOWN.getCode())
                    .build();
        }
        ChatClient client = AppContext.getBean(ChatClient.class);
        int zoneId = AppContext.getBean(ServerConfig.class).getServerId();
        // WORLD/SYSTEM 的 zoneId 由 game 权威填充（ChatClient.history 内处理）；
        // limit 钳制 [20, 50]（下限 20：补洞一次拉全缺口段，减少往返）
        int limit = Math.min(Math.max(rq.getLimit() <= 0 ? 50 : rq.getLimit(), 20), 50);
        ChatHistoryRq adjusted = rq.getLimit() == limit ? rq
                : rq.toBuilder().setLimit(limit).build();
        return client.history(actor.getRoleId(), zoneId, adjusted);
    }
}
