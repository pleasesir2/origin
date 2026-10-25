package org.playmore.game.domain.logic.playerservice.chat;

import com.google.inject.Singleton;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.GatewayMetric;
import org.playmore.common.transport.TransportCmd;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.util.VertxHolder;

import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 网关离线 → 逐玩家下线通知（分片限流，docs/refactor/49 D3）。
 * <p>
 * <b>为什么分片</b>：单网关 3000 连接 ⇒ 一次性向 3000 个 PlayerActor 投递
 * {@code CLIENT_DISCONNECT} 会造成 EventBus 瞬时洪峰（每投递 = PlayerEvent 归并入口一次
 * 派发）。按 {@code notify-batch}（默认 200）/ {@code notify-interval-ms}（默认 20ms）切片，
 * 3000 条 ≈ 150ms 内匀速送达。
 * <p>
 * <b>复用 CLIENT_DISCONNECT 而不新增事件</b>：{@code PlayerActor.handleClientDisconnect}
 * 已具备全部语义 —— 完整 channelId 比对（顶号安全）、{@code isOnline()} 幂等、场景
 * best-effort 离场、{@code dealAfterLogOut()}。新增事件等于复制一份下线流程。
 * 载荷 {@link RpcRequest} 是 protobuf，符合 EventBus 载荷白名单（§1.3）。
 * <p>
 * <b>非必达</b>：Actor 已被 TTL 淘汰即丢弃（不为下线把玩家从存档拉起来）。
 * <p>
 * 线程模型：{@code enqueue} 在 ops 虚拟执行域调用（返回即释放执行域 slot）；
 * 分片由 Vert.x timer 驱动（EventLoop 线程），sendEvent 非阻塞。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class GatewayOfflineNotifier {

    private final Queue<PendingNotify> queue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean draining = new AtomicBoolean();

    private record PendingNotify(int gatewayServerId, long roleId, String channelId) {
    }

    /**
     * 入队受影响玩家并启动（或搭车）分片排空。
     * <p>
     * <b>顶号安全</b>：victims 来自 {@code removeGatewayAndCollect}（仅当前连接在该
     * gateway 的玩家），且 PlayerActor 侧还有完整 channelId 比对双保险。
     */
    public void enqueue(int gatewayServerId, List<ChatFanoutIndex.RoleChannel> victims) {
        for (var v : victims) {
            queue.add(new PendingNotify(gatewayServerId, v.roleId(), v.channelId()));
        }
        if (draining.compareAndSet(false, true)) {
            drainSlice();
        }
    }

    private void drainSlice() {
        int batch = AppConfig.getInt("chat.gateway-offline.notify-batch", 200);
        long intervalMs = AppConfig.getLong("chat.gateway-offline.notify-interval-ms", 20L);
        int sent = 0;
        PendingNotify n;
        while (sent < batch && (n = queue.poll()) != null) {
            RpcRequest rq = RpcRequest.newBuilder()
                    .setCmdId(TransportCmd.CLIENT_CLOSING_NTF)
                    .setRoleId(n.roleId())
                    .setFromServerId(n.gatewayServerId())
                    .setChannelId(PbChannelId.newBuilder()
                            .setChannelId(n.channelId())
                            .setGatewayServerId(n.gatewayServerId())
                            .build())
                    .build();
            VertxUtil.sendEvent(PlayerEvent.CLIENT_DISCONNECT, rq, String.valueOf(n.roleId()));
            sent++;
        }
        if (sent > 0) {
            MetricsManager.increment(GatewayMetric.OFFLINE_NOTIFIED, sent);
        }
        if (queue.isEmpty()) {
            draining.set(false);
            return;
        }
        // 单次定时器：TracedTimer 无单次 setTimer API，用 VertxHolder.vertx.setTimer
        //（doc/49 §4.3 注：定时器语义自持，无周期泄漏风险）
        VertxHolder.vertx.setTimer(intervalMs, id -> drainSlice());
    }
}
