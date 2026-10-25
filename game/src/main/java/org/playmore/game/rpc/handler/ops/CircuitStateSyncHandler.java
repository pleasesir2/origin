package org.playmore.game.rpc.handler.ops;

import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.circuit.CircuitBreaker;
import org.playmore.api.circuit.OverloadLevel;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.abs.BaseVoidHandler;
import org.playmore.common.circuit.CircuitCmd;
import org.playmore.common.circuit.CircuitStateSyncCodec;
import org.playmore.common.framework.proto.CircuitStateSyncNtf;
import org.playmore.game.rpc.route.GameHandlerRoutes;

/**
 * 熔断状态同步（account → 全部 game 节点广播，运维控制面 handler 化，D4）。
 * <p>
 * 原 {@code CircuitStateSyncApplier}：此前由 {@code GsEngine} 的特殊分支在
 * <b>gRPC event-loop 上直接执行</b>（线程安全只靠「应用动作只有一次 volatile 写」的隐性约束）。
 * 改造后作为 {@code route="ops"} 的普通 handler，在 game-ops 有界虚拟线程执行域
 * 直接执行（doc/refactor/48 §10.1，P4 迁移，删除 OpsActor 壳），
 * 后续控制面 handler 可以放心查 Mongo/Redis（D3）。
 * <p>
 * <b>Actor 无关证明</b>（实现 {@link ActorIndependentRpcHandler}，doc/48 §10.2.1）：
 * <ul>
 *   <li>不读写 PlayerActor 或其他 Actor 的内存状态 —— 应用动作只有
 *       {@code CircuitBreaker.syncFrom} 内部的一次 CAS/volatile 写；</li>
 *   <li>不要求任何 roleId / sceneId / entityId 的 mailbox 串行（newest-wins 语义）；</li>
 *   <li>每条消息自带全局时间戳幂等边界（时间戳旧于本地 → 拒绝），
 *       无序 / 并发到达由 newest-wins 收敛；</li>
 *   <li>action 内无 {@code PmFuture.await()}（纯 CPU + volatile 写，不阻塞虚拟线程）。</li>
 * </ul>
 * <p>
 * 请求 PB 由框架层按 cmdId 绑定解析（{@link #rqMessage()}）。
 * 2026-10-18 全服统一 body 模式：旧 Any(StringValue(JSON)) 滚动升级回退分支已删除。
 * <p>
 * <b>一致性</b>：newest-wins——过期同步（时间戳旧于本地，如本地 watchdog 刚自动置位）
 * 会被拒绝；完全重复的周期对账静默跳过。等级字符串非法时整条消息丢弃并告警，
 * 不影响本地状态。
 *
 * @author playmore
 */
@Log4j2
@CmdHandler(rqCmd = CircuitCmd.CIRCUIT_STATE_SYNC_NTF, rsCmd = 0, route = GameHandlerRoutes.OPS)
public class CircuitStateSyncHandler extends BaseVoidHandler implements ActorIndependentRpcHandler {

    @Override
    protected void action() {
        try {
            CircuitStateSyncCodec msg = decode();
            OverloadLevel target;
            try {
                target = OverloadLevel.valueOf(msg.level());
            } catch (IllegalArgumentException e) {
                log.error("熔断状态同步包含非法等级，已丢弃: level={}, fromServerId={}",
                        msg.level(), packet.getFromServerId());
                return;
            }
            boolean changed = CircuitBreaker.syncFrom(target, msg.reason(), msg.lastTripMillis(), "gm-sync");
            if (changed) {
                log.warn("熔断状态已同步: level={}, reason={}, remoteTripMillis={}, trigger={}, fromServerId={}",
                        target, msg.reason(), msg.lastTripMillis(), msg.source(), packet.getFromServerId());
            }
        } catch (Exception e) {
            log.error("应用熔断状态同步失败: cmdId={}, fromServerId={}",
                    packet.getCmdId(), packet.getFromServerId(), e);
        }
    }

    /**
     * 解码同步消息：框架已按 cmdId 注入 proto（2026-10-18 全服统一 body 模式，
     * 旧 Any(StringValue(JSON)) 遗留分支已随全服同时升级删除）。
     */
    private CircuitStateSyncCodec decode() throws Exception {
        return CircuitStateSyncCodec.of((CircuitStateSyncNtf) rqMessage());
    }
}
