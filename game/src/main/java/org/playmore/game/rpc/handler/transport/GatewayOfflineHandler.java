package org.playmore.game.rpc.handler.transport;

import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.config.AppContext;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.abs.BaseVoidHandler;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.metrics.impl.GatewayMetric;
import org.playmore.common.transport.TransportCmd;
import org.playmore.game.domain.logic.playerservice.chat.ChatFanoutIndex;
import org.playmore.game.domain.logic.playerservice.chat.GatewayOfflineDedup;
import org.playmore.game.domain.logic.playerservice.chat.GatewayOfflineNotifier;
import org.playmore.game.rpc.route.GameHandlerRoutes;

import java.util.List;

/**
 * 网关实例整体离线（docs/refactor/49 D3）。
 * <p>
 * <b>为什么 route="ops"</b>：网关下线是<b>进程级</b>控制面事件，索引清理只需做一次。
 * 改造前挂在 PlayerActor 的 @Subscribe 上（每玩家一个 Verticle ⇒ N 次全表扫描），
 * 且每个 PlayerActor 都会收到同一条 ShareEvent 广播。
 * <p>
 * <b>Actor 无关证明</b>（doc/48 §10.2.1）：只读写 ChatFanoutIndex（ConcurrentHashMap）与
 * 去重表（CAS）；不读写任何 Actor 内存状态（玩家下线经 EventBus 投递到各自 PlayerActor 执行）；
 * 幂等边界自带（gatewayServerId + 30s 窗口）；action 内无 PmFuture.await()。
 *
 * @author playmore
 */
@Log4j2
@CmdHandler(rqCmd = TransportCmd.GATEWAY_OFFLINE_NTF, rsCmd = 0, route = GameHandlerRoutes.OPS)
public class GatewayOfflineHandler extends BaseVoidHandler implements ActorIndependentRpcHandler {

    @Override
    protected void action() {
        int gatewayServerId = packet.getFromServerId();
        if (gatewayServerId <= 0) {
            log.warn("[gateway-offline] 无效 gatewayServerId, cmdId={}", packet.getCmdId());
            return;
        }
        long window = AppConfig.getLong("chat.gateway-offline.dedup-window-ms", 30_000L);
        if (!GatewayOfflineDedup.tryBegin(gatewayServerId, window)) {
            MetricsManager.increment(GatewayMetric.OFFLINE_EVENT, "result", "deduped");
            log.info("[gateway-offline] 重复事件已忽略 gatewayId={}", gatewayServerId);
            return;
        }
        MetricsManager.increment(GatewayMetric.OFFLINE_EVENT, "result", "applied");
        long start = System.nanoTime();
        List<ChatFanoutIndex.RoleChannel> victims =
                AppContext.getBean(ChatFanoutIndex.class).removeGatewayAndCollect(gatewayServerId);
        AppContext.getBean(GatewayOfflineNotifier.class).enqueue(gatewayServerId, victims);
        log.info("[gateway-offline] gatewayId={} 清理完成: 连接 {} 个, 扫描 {}us",
                gatewayServerId, victims.size(), (System.nanoTime() - start) / 1000);
    }
}
