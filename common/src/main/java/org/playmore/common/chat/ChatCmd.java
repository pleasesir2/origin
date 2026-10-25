// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml

package org.playmore.common.chat;

/**
 * 聊天命令 ID 常量（cmdId）。Rq/Rs 段 6001~6300；推送段 6301~6400。
 * Handler 注册在 game 模块（route="player"），game 内部转发到 chat 服（docs/refactor/44 §2.6）。
 * <p>
 * <b>编号段</b>：请求自 6001 起追加（RQ 奇数，RS = RQ + 1；上界开放）。
 * 历史空洞已冻结（6301~6400），新协议只往高位追加，不回填。
 * <p>
 * <b>常量名</b>由 proto message 名推导（{@code BeginGameRq} → {@code BEGIN_GAME_RQ}）：
 * 新增协议只需在 proto 里加 message，再跑 {@code generate.bat}，无需人肉挑号。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public final class ChatCmd {

    private ChatCmd() {
    }

    /** {@code playmore.chat.client.ChatSendRq} */
    public static final int CHAT_SEND_RQ = 6001;
    /** {@code playmore.chat.client.ChatSendRs} */
    public static final int CHAT_SEND_RS = 6002;

    /** {@code playmore.chat.client.ChatHistoryRq} */
    public static final int CHAT_HISTORY_RQ = 6003;
    /** {@code playmore.chat.client.ChatHistoryRs} */
    public static final int CHAT_HISTORY_RS = 6004;

    /** {@code playmore.chat.client.ChatSessionListRq} */
    public static final int CHAT_SESSION_LIST_RQ = 6005;
    /** {@code playmore.chat.client.ChatSessionListRs} */
    public static final int CHAT_SESSION_LIST_RS = 6006;

    /** {@code playmore.chat.client.ChatReadRq} */
    public static final int CHAT_READ_RQ = 6007;
    /** {@code playmore.chat.client.ChatReadRs} */
    public static final int CHAT_READ_RS = 6008;

    /** 拉黑操作 —— {@code playmore.chat.client.ChatBlockRq} */
    public static final int CHAT_BLOCK_RQ = 6011;
    /** {@code playmore.chat.client.ChatBlockRs} */
    public static final int CHAT_BLOCK_RS = 6012;

    /** {@code playmore.chat.client.ChatBlockListRq} */
    public static final int CHAT_BLOCK_LIST_RQ = 6013;
    /** {@code playmore.chat.client.ChatBlockListRs} */
    public static final int CHAT_BLOCK_LIST_RS = 6014;

    // 以下 cmdId 已随 message 删除而作废，号不回收（防止客户端旧包撞号）：
    // reserved: 6009 (playmore.chat.client.ChatSubscribeRq, removed)
    // reserved: 6010 (playmore.chat.client.ChatSubscribeRs, removed)
}
