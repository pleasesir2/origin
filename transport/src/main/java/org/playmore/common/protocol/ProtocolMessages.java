// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml

package org.playmore.common.protocol;

import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import org.playmore.common.login.LoginCmd;
import org.playmore.common.chat.ChatCmd;
import org.playmore.common.chat.ChatNtfCmd;
import org.playmore.common.groovy.GroovyCmd;
import org.playmore.common.circuit.CircuitCmd;
import org.playmore.common.transport.EventBusForwardCmd;
import org.playmore.common.transport.TransportCmd;
import org.playmore.common.transport.ChatRpcCmd;

/**
 * cmdId → protobuf message 的映射表。
 * <p>
 * 供网关 / 监控 / 调试按 cmdId 反序列化 payload 或打点 message 名，
 * 免去业务侧再维护一份 switch。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public final class ProtocolMessages {

    private ProtocolMessages() {
    }

    /**
     * cmdId → protobuf {@link Parser}（用于按 cmdId 反序列化 payload）。
     *
     * @param cmdId 协议 ID
     * @return 对应的 Parser，未知 cmdId 返回 {@code null}
     */
    public static Parser<? extends Message> parser(int cmdId) {
        switch (cmdId) {
            case LoginCmd.BEGIN_GAME_RQ: return org.playmore.common.login.proto.BeginGameRq.parser();
            case LoginCmd.BEGIN_GAME_RS: return org.playmore.common.login.proto.BeginGameRs.parser();
            case LoginCmd.ROLE_LOGIN_RQ: return org.playmore.common.login.proto.RoleLoginRq.parser();
            case LoginCmd.ROLE_LOGIN_RS: return org.playmore.common.login.proto.RoleLoginRs.parser();
            case ChatCmd.CHAT_SEND_RQ: return org.playmore.common.chat.client.proto.ChatSendRq.parser();
            case ChatCmd.CHAT_SEND_RS: return org.playmore.common.chat.client.proto.ChatSendRs.parser();
            case ChatCmd.CHAT_HISTORY_RQ: return org.playmore.common.chat.client.proto.ChatHistoryRq.parser();
            case ChatCmd.CHAT_HISTORY_RS: return org.playmore.common.chat.client.proto.ChatHistoryRs.parser();
            case ChatCmd.CHAT_SESSION_LIST_RQ: return org.playmore.common.chat.client.proto.ChatSessionListRq.parser();
            case ChatCmd.CHAT_SESSION_LIST_RS: return org.playmore.common.chat.client.proto.ChatSessionListRs.parser();
            case ChatCmd.CHAT_READ_RQ: return org.playmore.common.chat.client.proto.ChatReadRq.parser();
            case ChatCmd.CHAT_READ_RS: return org.playmore.common.chat.client.proto.ChatReadRs.parser();
            case ChatCmd.CHAT_BLOCK_RQ: return org.playmore.common.chat.client.proto.ChatBlockRq.parser();
            case ChatCmd.CHAT_BLOCK_RS: return org.playmore.common.chat.client.proto.ChatBlockRs.parser();
            case ChatCmd.CHAT_BLOCK_LIST_RQ: return org.playmore.common.chat.client.proto.ChatBlockListRq.parser();
            case ChatCmd.CHAT_BLOCK_LIST_RS: return org.playmore.common.chat.client.proto.ChatBlockListRs.parser();
            case ChatNtfCmd.BATCH_CHAT_MSG_NTF: return org.playmore.common.chat.client.proto.BatchChatMsgNtf.parser();
            case ChatNtfCmd.CHAT_MUTE_NTF: return org.playmore.common.chat.client.proto.ChatMuteNtf.parser();
            case ChatNtfCmd.CHAT_MSG_NTF: return org.playmore.common.chat.client.proto.ChatMsgNtf.parser();
            case ChatNtfCmd.CHAT_HINT_NTF: return org.playmore.common.chat.client.proto.ChatHintNtf.parser();
            case GroovyCmd.GROOVY_EXECUTE_RQ: return org.playmore.common.framework.proto.GroovyExecuteRq.parser();
            case GroovyCmd.GROOVY_EXECUTE_RS: return org.playmore.common.framework.proto.GroovyExecuteRs.parser();
            case CircuitCmd.CIRCUIT_STATE_SYNC_NTF: return org.playmore.common.framework.proto.CircuitStateSyncNtf.parser();
            case CircuitCmd.INVALIDATE_MUTE_NTF: return org.playmore.common.framework.proto.InvalidateMuteNtf.parser();
            case EventBusForwardCmd.EVENT_BUS_FORWARD_RQ: return org.playmore.common.internal.proto.EventBusForwardRq.parser();
            case TransportCmd.CLIENT_CLOSING_NTF: return org.playmore.common.framework.proto.ClientClosingNtf.parser();
            case TransportCmd.GATEWAY_OFFLINE_NTF: return org.playmore.common.framework.proto.GatewayOfflineNtf.parser();
            case ChatRpcCmd.CHAT_PUBLISH_RQ: return org.playmore.common.transport.proto.ChatPublishRq.parser();
            case ChatRpcCmd.CHAT_PUBLISH_RS: return org.playmore.common.transport.proto.ChatPublishRs.parser();
            case ChatRpcCmd.CHAT_HISTORY_RQ: return org.playmore.common.transport.proto.ChatHistoryRq.parser();
            case ChatRpcCmd.CHAT_HISTORY_RS: return org.playmore.common.transport.proto.ChatHistoryRs.parser();
            case ChatRpcCmd.CHAT_SESSIONS_RQ: return org.playmore.common.transport.proto.ChatSessionsRq.parser();
            case ChatRpcCmd.CHAT_SESSIONS_RS: return org.playmore.common.transport.proto.ChatSessionsRs.parser();
            case ChatRpcCmd.CHAT_READ_RQ: return org.playmore.common.transport.proto.ChatReadRq.parser();
            case ChatRpcCmd.CHAT_READ_RS: return org.playmore.common.transport.proto.ChatReadRs.parser();
            case ChatRpcCmd.CHAT_BLOCK_RQ: return org.playmore.common.transport.proto.ChatBlockRq.parser();
            case ChatRpcCmd.CHAT_BLOCK_RS: return org.playmore.common.transport.proto.ChatBlockRs.parser();
            case ChatRpcCmd.CHAT_BLOCK_LIST_RQ: return org.playmore.common.transport.proto.ChatBlockListRq.parser();
            case ChatRpcCmd.CHAT_BLOCK_LIST_RS: return org.playmore.common.transport.proto.ChatBlockListRs.parser();
            case ChatRpcCmd.CHAT_BROADCAST_RQ: return org.playmore.common.transport.proto.ChatBroadcastRq.parser();
            default: return null;
        }
    }

    /**
     * cmdId → 默认实例（用于启动期取「该 cmdId 的 Java 类」做泛型一致性比对，免反射）。
     *
     * @param cmdId 协议 ID
     * @return 对应的默认实例，未知 cmdId 返回 {@code null}
     */
    public static Message defaultInstance(int cmdId) {
        switch (cmdId) {
            case LoginCmd.BEGIN_GAME_RQ: return org.playmore.common.login.proto.BeginGameRq.getDefaultInstance();
            case LoginCmd.BEGIN_GAME_RS: return org.playmore.common.login.proto.BeginGameRs.getDefaultInstance();
            case LoginCmd.ROLE_LOGIN_RQ: return org.playmore.common.login.proto.RoleLoginRq.getDefaultInstance();
            case LoginCmd.ROLE_LOGIN_RS: return org.playmore.common.login.proto.RoleLoginRs.getDefaultInstance();
            case ChatCmd.CHAT_SEND_RQ: return org.playmore.common.chat.client.proto.ChatSendRq.getDefaultInstance();
            case ChatCmd.CHAT_SEND_RS: return org.playmore.common.chat.client.proto.ChatSendRs.getDefaultInstance();
            case ChatCmd.CHAT_HISTORY_RQ: return org.playmore.common.chat.client.proto.ChatHistoryRq.getDefaultInstance();
            case ChatCmd.CHAT_HISTORY_RS: return org.playmore.common.chat.client.proto.ChatHistoryRs.getDefaultInstance();
            case ChatCmd.CHAT_SESSION_LIST_RQ: return org.playmore.common.chat.client.proto.ChatSessionListRq.getDefaultInstance();
            case ChatCmd.CHAT_SESSION_LIST_RS: return org.playmore.common.chat.client.proto.ChatSessionListRs.getDefaultInstance();
            case ChatCmd.CHAT_READ_RQ: return org.playmore.common.chat.client.proto.ChatReadRq.getDefaultInstance();
            case ChatCmd.CHAT_READ_RS: return org.playmore.common.chat.client.proto.ChatReadRs.getDefaultInstance();
            case ChatCmd.CHAT_BLOCK_RQ: return org.playmore.common.chat.client.proto.ChatBlockRq.getDefaultInstance();
            case ChatCmd.CHAT_BLOCK_RS: return org.playmore.common.chat.client.proto.ChatBlockRs.getDefaultInstance();
            case ChatCmd.CHAT_BLOCK_LIST_RQ: return org.playmore.common.chat.client.proto.ChatBlockListRq.getDefaultInstance();
            case ChatCmd.CHAT_BLOCK_LIST_RS: return org.playmore.common.chat.client.proto.ChatBlockListRs.getDefaultInstance();
            case ChatNtfCmd.BATCH_CHAT_MSG_NTF: return org.playmore.common.chat.client.proto.BatchChatMsgNtf.getDefaultInstance();
            case ChatNtfCmd.CHAT_MUTE_NTF: return org.playmore.common.chat.client.proto.ChatMuteNtf.getDefaultInstance();
            case ChatNtfCmd.CHAT_MSG_NTF: return org.playmore.common.chat.client.proto.ChatMsgNtf.getDefaultInstance();
            case ChatNtfCmd.CHAT_HINT_NTF: return org.playmore.common.chat.client.proto.ChatHintNtf.getDefaultInstance();
            case GroovyCmd.GROOVY_EXECUTE_RQ: return org.playmore.common.framework.proto.GroovyExecuteRq.getDefaultInstance();
            case GroovyCmd.GROOVY_EXECUTE_RS: return org.playmore.common.framework.proto.GroovyExecuteRs.getDefaultInstance();
            case CircuitCmd.CIRCUIT_STATE_SYNC_NTF: return org.playmore.common.framework.proto.CircuitStateSyncNtf.getDefaultInstance();
            case CircuitCmd.INVALIDATE_MUTE_NTF: return org.playmore.common.framework.proto.InvalidateMuteNtf.getDefaultInstance();
            case EventBusForwardCmd.EVENT_BUS_FORWARD_RQ: return org.playmore.common.internal.proto.EventBusForwardRq.getDefaultInstance();
            case TransportCmd.CLIENT_CLOSING_NTF: return org.playmore.common.framework.proto.ClientClosingNtf.getDefaultInstance();
            case TransportCmd.GATEWAY_OFFLINE_NTF: return org.playmore.common.framework.proto.GatewayOfflineNtf.getDefaultInstance();
            case ChatRpcCmd.CHAT_PUBLISH_RQ: return org.playmore.common.transport.proto.ChatPublishRq.getDefaultInstance();
            case ChatRpcCmd.CHAT_PUBLISH_RS: return org.playmore.common.transport.proto.ChatPublishRs.getDefaultInstance();
            case ChatRpcCmd.CHAT_HISTORY_RQ: return org.playmore.common.transport.proto.ChatHistoryRq.getDefaultInstance();
            case ChatRpcCmd.CHAT_HISTORY_RS: return org.playmore.common.transport.proto.ChatHistoryRs.getDefaultInstance();
            case ChatRpcCmd.CHAT_SESSIONS_RQ: return org.playmore.common.transport.proto.ChatSessionsRq.getDefaultInstance();
            case ChatRpcCmd.CHAT_SESSIONS_RS: return org.playmore.common.transport.proto.ChatSessionsRs.getDefaultInstance();
            case ChatRpcCmd.CHAT_READ_RQ: return org.playmore.common.transport.proto.ChatReadRq.getDefaultInstance();
            case ChatRpcCmd.CHAT_READ_RS: return org.playmore.common.transport.proto.ChatReadRs.getDefaultInstance();
            case ChatRpcCmd.CHAT_BLOCK_RQ: return org.playmore.common.transport.proto.ChatBlockRq.getDefaultInstance();
            case ChatRpcCmd.CHAT_BLOCK_RS: return org.playmore.common.transport.proto.ChatBlockRs.getDefaultInstance();
            case ChatRpcCmd.CHAT_BLOCK_LIST_RQ: return org.playmore.common.transport.proto.ChatBlockListRq.getDefaultInstance();
            case ChatRpcCmd.CHAT_BLOCK_LIST_RS: return org.playmore.common.transport.proto.ChatBlockListRs.getDefaultInstance();
            case ChatRpcCmd.CHAT_BROADCAST_RQ: return org.playmore.common.transport.proto.ChatBroadcastRq.getDefaultInstance();
            default: return null;
        }
    }

    /**
     * cmdId → proto 全名（日志 / 监控打点用）。
     *
     * @param cmdId 协议 ID
     * @return proto 全名，未知 cmdId 返回 {@code null}
     */
    public static String messageName(int cmdId) {
        switch (cmdId) {
            case LoginCmd.BEGIN_GAME_RQ: return "playmore.login.BeginGameRq";
            case LoginCmd.BEGIN_GAME_RS: return "playmore.login.BeginGameRs";
            case LoginCmd.ROLE_LOGIN_RQ: return "playmore.login.RoleLoginRq";
            case LoginCmd.ROLE_LOGIN_RS: return "playmore.login.RoleLoginRs";
            case ChatCmd.CHAT_SEND_RQ: return "playmore.chat.client.ChatSendRq";
            case ChatCmd.CHAT_SEND_RS: return "playmore.chat.client.ChatSendRs";
            case ChatCmd.CHAT_HISTORY_RQ: return "playmore.chat.client.ChatHistoryRq";
            case ChatCmd.CHAT_HISTORY_RS: return "playmore.chat.client.ChatHistoryRs";
            case ChatCmd.CHAT_SESSION_LIST_RQ: return "playmore.chat.client.ChatSessionListRq";
            case ChatCmd.CHAT_SESSION_LIST_RS: return "playmore.chat.client.ChatSessionListRs";
            case ChatCmd.CHAT_READ_RQ: return "playmore.chat.client.ChatReadRq";
            case ChatCmd.CHAT_READ_RS: return "playmore.chat.client.ChatReadRs";
            case ChatCmd.CHAT_BLOCK_RQ: return "playmore.chat.client.ChatBlockRq";
            case ChatCmd.CHAT_BLOCK_RS: return "playmore.chat.client.ChatBlockRs";
            case ChatCmd.CHAT_BLOCK_LIST_RQ: return "playmore.chat.client.ChatBlockListRq";
            case ChatCmd.CHAT_BLOCK_LIST_RS: return "playmore.chat.client.ChatBlockListRs";
            case ChatNtfCmd.BATCH_CHAT_MSG_NTF: return "playmore.chat.client.BatchChatMsgNtf";
            case ChatNtfCmd.CHAT_MUTE_NTF: return "playmore.chat.client.ChatMuteNtf";
            case ChatNtfCmd.CHAT_MSG_NTF: return "playmore.chat.client.ChatMsgNtf";
            case ChatNtfCmd.CHAT_HINT_NTF: return "playmore.chat.client.ChatHintNtf";
            case GroovyCmd.GROOVY_EXECUTE_RQ: return "playmore.framework.GroovyExecuteRq";
            case GroovyCmd.GROOVY_EXECUTE_RS: return "playmore.framework.GroovyExecuteRs";
            case CircuitCmd.CIRCUIT_STATE_SYNC_NTF: return "playmore.framework.CircuitStateSyncNtf";
            case CircuitCmd.INVALIDATE_MUTE_NTF: return "playmore.framework.InvalidateMuteNtf";
            case EventBusForwardCmd.EVENT_BUS_FORWARD_RQ: return "playmore.internal.EventBusForwardRq";
            case TransportCmd.CLIENT_CLOSING_NTF: return "playmore.framework.ClientClosingNtf";
            case TransportCmd.GATEWAY_OFFLINE_NTF: return "playmore.framework.GatewayOfflineNtf";
            case ChatRpcCmd.CHAT_PUBLISH_RQ: return "playmore.transport.ChatPublishRq";
            case ChatRpcCmd.CHAT_PUBLISH_RS: return "playmore.transport.ChatPublishRs";
            case ChatRpcCmd.CHAT_HISTORY_RQ: return "playmore.transport.ChatHistoryRq";
            case ChatRpcCmd.CHAT_HISTORY_RS: return "playmore.transport.ChatHistoryRs";
            case ChatRpcCmd.CHAT_SESSIONS_RQ: return "playmore.transport.ChatSessionsRq";
            case ChatRpcCmd.CHAT_SESSIONS_RS: return "playmore.transport.ChatSessionsRs";
            case ChatRpcCmd.CHAT_READ_RQ: return "playmore.transport.ChatReadRq";
            case ChatRpcCmd.CHAT_READ_RS: return "playmore.transport.ChatReadRs";
            case ChatRpcCmd.CHAT_BLOCK_RQ: return "playmore.transport.ChatBlockRq";
            case ChatRpcCmd.CHAT_BLOCK_RS: return "playmore.transport.ChatBlockRs";
            case ChatRpcCmd.CHAT_BLOCK_LIST_RQ: return "playmore.transport.ChatBlockListRq";
            case ChatRpcCmd.CHAT_BLOCK_LIST_RS: return "playmore.transport.ChatBlockListRs";
            case ChatRpcCmd.CHAT_BROADCAST_RQ: return "playmore.transport.ChatBroadcastRq";
            default: return null;
        }
    }

    /**
     * cmdId → 常量名（如 {@code BEGIN_GAME_RQ}）。
     *
     * @param cmdId 协议 ID
     * @return 常量名，未知 cmdId 返回 {@code null}
     */
    public static String constantName(int cmdId) {
        switch (cmdId) {
            case LoginCmd.BEGIN_GAME_RQ: return "BEGIN_GAME_RQ";
            case LoginCmd.BEGIN_GAME_RS: return "BEGIN_GAME_RS";
            case LoginCmd.ROLE_LOGIN_RQ: return "ROLE_LOGIN_RQ";
            case LoginCmd.ROLE_LOGIN_RS: return "ROLE_LOGIN_RS";
            case ChatCmd.CHAT_SEND_RQ: return "CHAT_SEND_RQ";
            case ChatCmd.CHAT_SEND_RS: return "CHAT_SEND_RS";
            case ChatCmd.CHAT_HISTORY_RQ: return "CHAT_HISTORY_RQ";
            case ChatCmd.CHAT_HISTORY_RS: return "CHAT_HISTORY_RS";
            case ChatCmd.CHAT_SESSION_LIST_RQ: return "CHAT_SESSION_LIST_RQ";
            case ChatCmd.CHAT_SESSION_LIST_RS: return "CHAT_SESSION_LIST_RS";
            case ChatCmd.CHAT_READ_RQ: return "CHAT_READ_RQ";
            case ChatCmd.CHAT_READ_RS: return "CHAT_READ_RS";
            case ChatCmd.CHAT_BLOCK_RQ: return "CHAT_BLOCK_RQ";
            case ChatCmd.CHAT_BLOCK_RS: return "CHAT_BLOCK_RS";
            case ChatCmd.CHAT_BLOCK_LIST_RQ: return "CHAT_BLOCK_LIST_RQ";
            case ChatCmd.CHAT_BLOCK_LIST_RS: return "CHAT_BLOCK_LIST_RS";
            case ChatNtfCmd.BATCH_CHAT_MSG_NTF: return "BATCH_CHAT_MSG_NTF";
            case ChatNtfCmd.CHAT_MUTE_NTF: return "CHAT_MUTE_NTF";
            case ChatNtfCmd.CHAT_MSG_NTF: return "CHAT_MSG_NTF";
            case ChatNtfCmd.CHAT_HINT_NTF: return "CHAT_HINT_NTF";
            case GroovyCmd.GROOVY_EXECUTE_RQ: return "GROOVY_EXECUTE_RQ";
            case GroovyCmd.GROOVY_EXECUTE_RS: return "GROOVY_EXECUTE_RS";
            case CircuitCmd.CIRCUIT_STATE_SYNC_NTF: return "CIRCUIT_STATE_SYNC_NTF";
            case CircuitCmd.INVALIDATE_MUTE_NTF: return "INVALIDATE_MUTE_NTF";
            case EventBusForwardCmd.EVENT_BUS_FORWARD_RQ: return "EVENT_BUS_FORWARD_RQ";
            case TransportCmd.CLIENT_CLOSING_NTF: return "CLIENT_CLOSING_NTF";
            case TransportCmd.GATEWAY_OFFLINE_NTF: return "GATEWAY_OFFLINE_NTF";
            case ChatRpcCmd.CHAT_PUBLISH_RQ: return "CHAT_PUBLISH_RQ";
            case ChatRpcCmd.CHAT_PUBLISH_RS: return "CHAT_PUBLISH_RS";
            case ChatRpcCmd.CHAT_HISTORY_RQ: return "CHAT_HISTORY_RQ";
            case ChatRpcCmd.CHAT_HISTORY_RS: return "CHAT_HISTORY_RS";
            case ChatRpcCmd.CHAT_SESSIONS_RQ: return "CHAT_SESSIONS_RQ";
            case ChatRpcCmd.CHAT_SESSIONS_RS: return "CHAT_SESSIONS_RS";
            case ChatRpcCmd.CHAT_READ_RQ: return "CHAT_READ_RQ";
            case ChatRpcCmd.CHAT_READ_RS: return "CHAT_READ_RS";
            case ChatRpcCmd.CHAT_BLOCK_RQ: return "CHAT_BLOCK_RQ";
            case ChatRpcCmd.CHAT_BLOCK_RS: return "CHAT_BLOCK_RS";
            case ChatRpcCmd.CHAT_BLOCK_LIST_RQ: return "CHAT_BLOCK_LIST_RQ";
            case ChatRpcCmd.CHAT_BLOCK_LIST_RS: return "CHAT_BLOCK_LIST_RS";
            case ChatRpcCmd.CHAT_BROADCAST_RQ: return "CHAT_BROADCAST_RQ";
            default: return null;
        }
    }
}
