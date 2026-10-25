package org.playmore.account.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.circuit.CircuitBreaker;
import org.playmore.common.circuit.CircuitCmd;
import org.playmore.common.circuit.CircuitStateSyncCodec;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.RpcGameServiceClient;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.ServerType;

/**
 * 熔断状态跨进程同步服务（account → 全部 game 节点）。
 * <p>
 * <b>解决的问题</b>：{@code CircuitBreaker} 是进程内 volatile 状态，而全部降级作用点
 * （登录准入 / 热点广播降频）都在 game 进程；GM 接口又挂在 account 进程。
 * 本服务在状态变更后通过 {@code RpcGameService.Broadcast}（{@code scope=ALL}，复用网关下线
 * 广播同款机制）把当前状态推送到所有 game 节点，由 game 侧按 newest-wins 幂等应用。
 * <p>
 * <b>触发点</b>：
 * <ul>
 *   <li>即时广播：GM {@code /gm/circuit/trip|reset} 置位/解除成功后（{@code gm-trip / gm-reset}）；</li>
 *   <li>周期对账：{@code CircuitSyncComponent} 定时全量重广播（{@code periodic}），
 *       覆盖 game 重启、瞬时断连等丢包场景——重放幂等，见
 *       {@link CircuitBreaker#syncFrom}。</li>
 * </ul>
 * <p>
 * <b>可靠性语义</b>：单条广播为 fire-and-forget，逐节点失败只记日志不重试，
 * 一律由周期性对账兜底收敛；因此 game 侧状态为<b>最终一致</b>（对账间隔内可能滞后）。
 * <p>
 * <b>多 account 节点限制</b>：状态权威源是「接收 GM 调用的那个 account 节点的本进程内存」，
 * 多 account 节点间状态不互相同步——集群部署时需对所有 account 节点分别调用 GM 接口
 * （或后续演进为 Redis 等外部权威源）。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class CircuitSyncService {

    private final RpcGameServiceClient gameService;

    @Inject
    public CircuitSyncService(RpcGameServiceClient gameService) {
        this.gameService = gameService;
    }

    /**
     * 异步广播当前熔断状态到全部 game 节点。
     * <p>
     * 调用方不阻塞等待结果（可在 Vert.x event-loop 上安全调用）；
     * 失败仅记日志，由周期性对账兜底。
     *
     * @param trigger 触发源标识（gm-trip / gm-reset / periodic），仅用于日志与观测
     */
    public void broadcastCurrentState(String trigger) {
        try {
            RpcRequest.Builder builder = RpcRequest.newBuilder()
                    .setCmdId(CircuitCmd.CIRCUIT_STATE_SYNC_NTF)
                    .setRouteMeta(RpcRoutes.all(ServerType.GAME).toProto());
            // 线格式由 cmdId 定型（proto），统一经 TransportBody 写入 body（v2 线格式）
            TransportBody.write(builder, CircuitStateSyncCodec.encode(
                    CircuitBreaker.level().name(),
                    CircuitBreaker.reason(),
                    CircuitBreaker.lastTripMillis(),
                    trigger));
            gameService.cast(builder.build())
                    .onSuccess(ignored -> log.info("熔断状态广播调用完成: trigger={}, level={}"
                            + "（若目标节点为 0 会有传输层 WARN 日志）",
                            trigger, CircuitBreaker.level()))
                    .onFailure(err -> log.error("熔断状态广播失败: trigger={}, level={}；"
                            + "异常节点将由周期性对账兖底收敛", trigger, CircuitBreaker.level(), err));
        } catch (Exception e) {
            log.error("熔断状态广播异常: trigger={}", trigger, e);
        }
    }
}
