// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml

package org.playmore.common.transport;

/**
 * 聊天服内部 RPC 命令 ID 常量（cmdId）。
 * 编号段：9401~9500。Game/Account 经 RpcChatService.Call 路由到 chat 服 @CmdHandler。
 * CHAT_BROADCAST_RQ（9413）：chat → game 聊天广播（ChatBroadcastRq 作为 Cast body 载荷，
 * 2026-10-18 从独立 gRPC 方法 ChatBroadcast 归并进 RpcGameService.Cast）。
 * <p>
 * <b>编号段</b>：请求 9401~9500（RQ 奇数，RS = RQ + 1）。
 * <p>
 * <b>常量名</b>由 proto message 名推导（{@code BeginGameRq} → {@code BEGIN_GAME_RQ}）：
 * 新增协议只需在 proto 里加 message，再跑 {@code generate.bat}，无需人肉挑号。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public final class ChatRpcCmd {

    private ChatRpcCmd() {
    }

    /** chat 服务的业务协议（经 RpcChatService.Call + cmdId 分发到 @CmdHandler） —— {@code playmore.transport.ChatPublishRq} */
    public static final int CHAT_PUBLISH_RQ = 9401;
    /** {@code playmore.transport.ChatPublishRs} */
    public static final int CHAT_PUBLISH_RS = 9402;

    /** {@code playmore.transport.ChatHistoryRq} */
    public static final int CHAT_HISTORY_RQ = 9403;
    /** {@code playmore.transport.ChatHistoryRs} */
    public static final int CHAT_HISTORY_RS = 9404;

    /** {@code playmore.transport.ChatSessionsRq} */
    public static final int CHAT_SESSIONS_RQ = 9405;
    /** {@code playmore.transport.ChatSessionsRs} */
    public static final int CHAT_SESSIONS_RS = 9406;

    /** {@code playmore.transport.ChatReadRq} */
    public static final int CHAT_READ_RQ = 9407;
    /** {@code playmore.transport.ChatReadRs} */
    public static final int CHAT_READ_RS = 9408;

    /** 私聊黑名单操作（game 转发 / GM 直调，docs/refactor/45） —— {@code playmore.transport.ChatBlockRq} */
    public static final int CHAT_BLOCK_RQ = 9409;
    /** {@code playmore.transport.ChatBlockRs} */
    public static final int CHAT_BLOCK_RS = 9410;

    /** {@code playmore.transport.ChatBlockListRq} */
    public static final int CHAT_BLOCK_LIST_RQ = 9411;
    /** {@code playmore.transport.ChatBlockListRs} */
    public static final int CHAT_BLOCK_LIST_RS = 9412;

    /** chat → game：聊天广播请求（game 查本地频道索引选择性扇出，gateway 保持纯转发零业务） —— {@code playmore.transport.ChatBroadcastRq} */
    public static final int CHAT_BROADCAST_RQ = 9413;
}
