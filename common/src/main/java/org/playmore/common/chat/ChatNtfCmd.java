// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml

package org.playmore.common.chat;

/**
 * 聊天 → 客户端推送命令 ID 常量（cmdId）。
 * 由 chat 服经 gateway 订阅表扇出推给客户端，无请求侧配对。
 * <p>
 * <b>编号段</b>：推送 6301~6400（仅偶数号，逐 2 追加）。
 * <p>
 * <b>常量名</b>由 proto message 名推导（{@code BeginGameRq} → {@code BEGIN_GAME_RQ}）：
 * 新增协议只需在 proto 里加 message，再跑 {@code generate.bat}，无需人肉挑号。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public final class ChatNtfCmd {

    private ChatNtfCmd() {
    }

    /** 合并下发（S1 扩散风暴防护：50ms 窗口聚合，§10.6.2） —— {@code playmore.chat.client.BatchChatMsgNtf} */
    public static final int BATCH_CHAT_MSG_NTF = 6302;

    /** {@code playmore.chat.client.ChatMuteNtf} */
    public static final int CHAT_MUTE_NTF = 6304;

    /** {@code playmore.chat.client.ChatMsgNtf} */
    public static final int CHAT_MSG_NTF = 6306;

    /** 拉模式兜底（L3 降级：只推水位提示 ~20B，§10.6.7） —— {@code playmore.chat.client.ChatHintNtf} */
    public static final int CHAT_HINT_NTF = 6308;

    // 以下 cmdId 已随 message 删除而作废，号不回收（防止客户端旧包撞号）：
    // reserved: 6301 (playmore.chat.client.ChatMsgNtf#odd-discarded, removed)
    // reserved: 6303 (playmore.chat.client.ChatHintNtf#odd-discarded, removed)
}
