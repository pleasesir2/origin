// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml

package org.playmore.common.transport;

/**
 * EventBus 直通转发命令 ID 常量（cmdId）。
 * 编号段：9201~9300。由各服务 RpcCmdRouter 的 EventBusForwardHook 处理，不走 @CmdHandler。
 * <p>
 * <b>编号段</b>：请求 9201~9300（RQ 奇数，RS = RQ + 1）。
 * <p>
 * <b>常量名</b>由 proto message 名推导（{@code BeginGameRq} → {@code BEGIN_GAME_RQ}）：
 * 新增协议只需在 proto 里加 message，再跑 {@code generate.bat}，无需人肉挑号。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public final class EventBusForwardCmd {

    private EventBusForwardCmd() {
    }

    /** 跨进程 EventBus 直投载荷（cmdId = EventBusForwardCmd.EVENT_BUS_FORWARD_RQ）。 —— {@code playmore.internal.EventBusForwardRq} */
    public static final int EVENT_BUS_FORWARD_RQ = 9201;
}
