// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml

package org.playmore.common.transport;

/**
 * 传输控制面命令 ID 常量（cmdId）。
 * 编号段：9301~9400（Ntf 单向推送）。由 closeStatus 归一化而来，无业务 payload。
 * <p>
 * <b>编号段</b>：推送 9301~9400（仅偶数号，逐 2 追加）。
 * <p>
 * <b>常量名</b>由 proto message 名推导（{@code BeginGameRq} → {@code BEGIN_GAME_RQ}）：
 * 新增协议只需在 proto 里加 message，再跑 {@code generate.bat}，无需人肉挑号。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public final class TransportCmd {

    private TransportCmd() {
    }

    /** 客户端断开连接（gateway → game，由 closeStatus 归一化而来；无业务 payload） —— {@code playmore.framework.ClientClosingNtf} */
    public static final int CLIENT_CLOSING_NTF = 9302;

    /** 网关下线广播（gateway → game，由 closeStatus 归一化而来；无业务 payload） —— {@code playmore.framework.GatewayOfflineNtf} */
    public static final int GATEWAY_OFFLINE_NTF = 9304;

    // 以下 cmdId 已随 message 删除而作废，号不回收（防止客户端旧包撞号）：
    // reserved: 9301 (playmore.framework.ClientClosingRq, removed)
    // reserved: 9303 (playmore.framework.GatewayOfflineRq, removed)
}
