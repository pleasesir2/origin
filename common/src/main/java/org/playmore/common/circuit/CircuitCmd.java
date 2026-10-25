// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml

package org.playmore.common.circuit;

/**
 * 框架控制面单向推送命令 ID 常量（cmdId）。编号段：9101~9200（仅偶数号）。
 * 熔断状态同步走 CircuitStateSyncCodec 编解码；
 * 禁言缓存失效（InvalidateMuteNtf）由 account GM 操作后 cast 到 game。
 * <p>
 * <b>编号段</b>：推送 9101~9200（仅偶数号，逐 2 追加）。
 * <p>
 * <b>常量名</b>由 proto message 名推导（{@code BeginGameRq} → {@code BEGIN_GAME_RQ}）：
 * 新增协议只需在 proto 里加 message，再跑 {@code generate.bat}，无需人肉挑号。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public final class CircuitCmd {

    private CircuitCmd() {
    }

    /** 熔断状态同步推送（account → 全部 game；fire-and-forget） —— {@code playmore.framework.CircuitStateSyncNtf} */
    public static final int CIRCUIT_STATE_SYNC_NTF = 9102;

    /** 禁言缓存失效推送（account → game；GM 禁言/解禁后 fire-and-forget， —— {@code playmore.framework.InvalidateMuteNtf} */
    public static final int INVALIDATE_MUTE_NTF = 9104;

    // 以下 cmdId 已随 message 删除而作废，号不回收（防止客户端旧包撞号）：
    // reserved: 9101 (playmore.framework.CircuitStateSyncRq, removed)
}
