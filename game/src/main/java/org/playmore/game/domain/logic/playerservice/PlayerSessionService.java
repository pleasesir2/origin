package org.playmore.game.domain.logic.playerservice;

import com.google.inject.Singleton;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.annotation.ExternalSubscribe;
import org.playmore.api.annotation.Subscribe;
import org.playmore.api.config.AppContext;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.PlayerMetric;
import org.playmore.common.msg.ChannelId;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.game.domain.logic.playerservice.chat.ChatFanoutIndex;
import org.playmore.game.domain.logic.shared.PlayerManagerComponent;

import java.util.Objects;

/**
 * 玩家会话事件服务（PlayerActor 剩余订阅逻辑的外置载体）。
 * <p>
 * 承载与玩家会话强耦合的 EventBus 订阅逻辑（客户端断线 / 慢玩家踢出），
 * {@code @Subscribe} 注解与方法声明保留在 {@link PlayerActor}（薄壳委托），
 * 由编译期 dispatcher 在 PlayerActor 的消息上下文中串行执行，线程语义不变。
 * <p>
 * <b>每玩家实例</b>（非 Guice 单例）：kick 幂等状态（{@code lastKick}）是玩家级状态，
 * 由 Actor 单线程模型保证线程安全。
 *
 * @author playmore
 */
@Singleton
public class PlayerSessionService {

    private static final Logger log = LogManager.getLogger(PlayerSessionService.class);

    /**
     * 处理客户端断开连接。
     * <p>
     * 由 ClientDisconnectHandler（route="ops"）先按 channelId 清 {@code ChatFanoutIndex}，
     * 再投递本事件。此处做登出 / 场景离场；索引清理是幂等第二道。
     * 在 PlayerActor 的虚拟线程中执行，保证线程安全。
     * <p>
     * <b>W2-2</b>：断线校验从「仅比较 gatewayId」加强为「比较完整 channelId」
     * （连接串 + gatewayServerId），旧连接的断线回调不得登出重连后的新连接。
     *
     * @param msg    来自 Gateway 的断线消息
     */
    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(playerEvent = PlayerEvent.CLIENT_DISCONNECT))
    public void handleClientDisconnect(RpcRequest msg) {
        PlayerActor player = VertxUtil.actor();
        if (!player.isOnline()) {
            return;
        }

        final ChannelId current = player.getChannelId();
        final PbChannelId msgChannel = msg.getChannelId();

        // 比较完整 channelId：同一 gatewayId 下的旧连接回调不得影响新连接
        boolean matchCurrent = current != null
                && current.gatewayServerId() == msgChannel.getGatewayServerId()
                && Objects.equals(current.channelId(), msgChannel.getChannelId());
        if (!matchCurrent) {
            MetricsManager.increment(PlayerMetric.DISCONNECT_STALE);
            log.info("忽略旧连接的断线通知, roleId: {}, 通知连接: {}@{}, 当前连接: {}",
                    player.getRoleId(), msgChannel.getChannelId(), msgChannel.getGatewayServerId(), current);
            return;
        }

        log.info("roleId: {}, channelId: {} 客户端断开连接, 执行登出逻辑",
                player.getRoleId(), current.channelId());

        AppContext.getBean(ChatFanoutIndex.class).removeChannelIfCurrent(player.getRoleId(), current);

        // 清除账号连接信息
        if (player.getAccount() != null) {
            player.getAccount().setChannelId(null);
        }

        // 执行登出后的处理逻辑。部署期提前 pin、但尚未 rolelogin 的玩家不在在线集合里，这里解开。
        player.dealAfterLogOut();
        AppContext.getBean(PlayerManagerComponent.class).unpinIfOffline(player.getRoleId());
    }
}
