// ⚠️ 自动生成代码 — 禁止手动修改！
// 生成器: ProtocolIdCodeGenerator
// 数据源: codegen/protocol-segments.yml + codegen/protocol-id-registry.yml

package org.playmore.game.rpc.chat;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import org.playmore.api.config.AppContext;
import org.playmore.api.exception.GameError;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.grpc.GrpcTransportLauncher;
import org.playmore.common.transport.grpc.proxy.RpcCallRuntime;
import org.playmore.common.transport.grpc.proxy.RpcMethodHandle;
import org.playmore.common.transport.grpc.router.ServiceRouter;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;
import org.playmore.common.util.PmFuture;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.proto.ChatPublishRs;
import org.playmore.common.transport.proto.ChatPublishRq;
import org.playmore.common.transport.proto.ChatHistoryRs;
import org.playmore.common.transport.proto.ChatHistoryRq;
import org.playmore.common.transport.proto.ChatSessionsRs;
import org.playmore.common.transport.proto.ChatSessionsRq;
import org.playmore.common.transport.proto.ChatReadRs;
import org.playmore.common.transport.proto.ChatReadRq;
import org.playmore.common.transport.proto.ChatBlockRs;
import org.playmore.common.transport.proto.ChatBlockRq;
import org.playmore.common.transport.proto.ChatBlockListRs;
import org.playmore.common.transport.proto.ChatBlockListRq;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import java.util.concurrent.TimeUnit;

/**
 * ChatRpcCmd 段内部 RPC 强类型调用门面（按账本 rq/rs 对生成）。
 * <p>
 * 统一承担四件事，调用方回到强类型写法（不再手拼 {@code RpcRequest} / 手持 Parser 解包）：
 * <ul>
 *   <li><b>封包</b>：{@code RpcRequest{cmd_id, role_id, body}}（{@link TransportBody} 收口）；</li>
 *   <li><b>解包</b>：{@code RpcResponse.rpc_request.body} 按协议 Parser 反序列化；</li>
 *   <li><b>错误码兜底</b>：空体 / 坏包 → 回填 {@code Rs.code}（空体取信封 code，
 *       再兜底 {@code SERVER_EXCEPTION}）；调用异常 / 超时 → {@code RPC_TIMEOUT}；</li>
 *   <li><b>超时</b>：consumer 配置 timeout 之上的 {@code PmFuture.await} 硬超时双保险（1200ms）。</li>
 * </ul>
 * <p>
 * 治理键（timeout/retries 按协议覆盖）：{@code transport.conf} 的
 * {@code consumers.<Consumer>.methods { "call:<RQ常量名>" { ... } }}；未配置回落 "call"。
 * <b>约束</b>：Rs 协议必须含 {@code int32 code} 字段（错误码回填依赖）；
 * 新增/删除协议后跑 {@code generate.bat} 自动同步本类。
 * <p>
 * <b>宿主模块要求</b>：本类经 {@code AppContext.getBean(GrpcTransportLauncher.class)}
 * 延迟取 ServiceRouter —— 宿主模块 Guice Module 必须声明
 * {@code bind(GrpcTransportLauncher.class).toInstance(transportLauncher)}。
 *
 * @author AUTO-GENERATED INFRASTRUCTURE
 */
public final class ChatRpcClient {

    /** 调用方硬超时（须大于 consumer 配置 timeout） */
    private static final long HARD_TIMEOUT_MS = 1200L;
    private static final TimeUnit MS = TimeUnit.MILLISECONDS;

    private static final Logger LOG = LogManager.getLogger(ChatRpcClient.class);

    private static final Descriptors.FieldDescriptor ROUTE_META =
            RpcRequest.getDescriptor().findFieldByName("route_meta");

    private final RpcCallRuntime runtime = new RpcCallRuntime("RpcChatService", ChatRpcClient::router);

    /** 延迟取 router（与生成的 ClientProxy 同款：构造期零触达，首次调用才求值） */
    private static ServiceRouter router() {
        return AppContext.getBean(GrpcTransportLauncher.class).getServiceRouter();
    }

    private final RpcMethodHandle chatPublishHandle = runtime.methodHandle("call:CHAT_PUBLISH_RQ",
            RpcCallRuntime.serviceMethod("RpcChatService", "Call"), ROUTE_META);

    private final RpcMethodHandle chatHistoryHandle = runtime.methodHandle("call:CHAT_HISTORY_RQ",
            RpcCallRuntime.serviceMethod("RpcChatService", "Call"), ROUTE_META);

    private final RpcMethodHandle chatSessionsHandle = runtime.methodHandle("call:CHAT_SESSIONS_RQ",
            RpcCallRuntime.serviceMethod("RpcChatService", "Call"), ROUTE_META);

    private final RpcMethodHandle chatReadHandle = runtime.methodHandle("call:CHAT_READ_RQ",
            RpcCallRuntime.serviceMethod("RpcChatService", "Call"), ROUTE_META);

    private final RpcMethodHandle chatBlockHandle = runtime.methodHandle("call:CHAT_BLOCK_RQ",
            RpcCallRuntime.serviceMethod("RpcChatService", "Call"), ROUTE_META);

    private final RpcMethodHandle chatBlockListHandle = runtime.methodHandle("call:CHAT_BLOCK_LIST_RQ",
            RpcCallRuntime.serviceMethod("RpcChatService", "Call"), ROUTE_META);

    /** {@link ChatRpcCmd.CHAT_PUBLISH_RQ}(9401)：强类型调用，解包 ChatPublishRs（错误码兜底 + 硬超时内建，永不返回 null） */
    public ChatPublishRs chatPublish(long roleId, ChatPublishRq rq) {
        try {
            RpcRequest request = pack(ChatRpcCmd.CHAT_PUBLISH_RQ, roleId, rq);
            RpcResponse rpcRs = PmFuture.await(runtime.invoke(chatPublishHandle, request), HARD_TIMEOUT_MS, MS);
            ChatPublishRs rs = parseBody(rpcRs, ChatPublishRs.parser());
            if (rs != null) {
                return rs;
            }
            return ChatPublishRs.newBuilder().setCode(errorCodeOf(rpcRs)).build();
        } catch (Throwable t) {
            // 超时 / 调用失败：兜底折算 RPC_TIMEOUT，但必须留痕（否则只剩 Rs.code=101，排障无线索）
            LOG.warn("ChatRpcCmd.CHAT_PUBLISH_RQ 调用失败（超时 / 无可用节点 / 传输层异常）, 兜底 code=RPC_TIMEOUT(101)", t);
            return ChatPublishRs.newBuilder().setCode(GameError.RPC_TIMEOUT.getCode()).build();
        }
    }

    /** {@link ChatRpcCmd.CHAT_HISTORY_RQ}(9403)：强类型调用，解包 ChatHistoryRs（错误码兜底 + 硬超时内建，永不返回 null） */
    public ChatHistoryRs chatHistory(long roleId, ChatHistoryRq rq) {
        try {
            RpcRequest request = pack(ChatRpcCmd.CHAT_HISTORY_RQ, roleId, rq);
            RpcResponse rpcRs = PmFuture.await(runtime.invoke(chatHistoryHandle, request), HARD_TIMEOUT_MS, MS);
            ChatHistoryRs rs = parseBody(rpcRs, ChatHistoryRs.parser());
            if (rs != null) {
                return rs;
            }
            return ChatHistoryRs.newBuilder().setCode(errorCodeOf(rpcRs)).build();
        } catch (Throwable t) {
            // 超时 / 调用失败：兜底折算 RPC_TIMEOUT，但必须留痕（否则只剩 Rs.code=101，排障无线索）
            LOG.warn("ChatRpcCmd.CHAT_HISTORY_RQ 调用失败（超时 / 无可用节点 / 传输层异常）, 兜底 code=RPC_TIMEOUT(101)", t);
            return ChatHistoryRs.newBuilder().setCode(GameError.RPC_TIMEOUT.getCode()).build();
        }
    }

    /** {@link ChatRpcCmd.CHAT_SESSIONS_RQ}(9405)：强类型调用，解包 ChatSessionsRs（错误码兜底 + 硬超时内建，永不返回 null） */
    public ChatSessionsRs chatSessions(long roleId, ChatSessionsRq rq) {
        try {
            RpcRequest request = pack(ChatRpcCmd.CHAT_SESSIONS_RQ, roleId, rq);
            RpcResponse rpcRs = PmFuture.await(runtime.invoke(chatSessionsHandle, request), HARD_TIMEOUT_MS, MS);
            ChatSessionsRs rs = parseBody(rpcRs, ChatSessionsRs.parser());
            if (rs != null) {
                return rs;
            }
            return ChatSessionsRs.newBuilder().setCode(errorCodeOf(rpcRs)).build();
        } catch (Throwable t) {
            // 超时 / 调用失败：兜底折算 RPC_TIMEOUT，但必须留痕（否则只剩 Rs.code=101，排障无线索）
            LOG.warn("ChatRpcCmd.CHAT_SESSIONS_RQ 调用失败（超时 / 无可用节点 / 传输层异常）, 兜底 code=RPC_TIMEOUT(101)", t);
            return ChatSessionsRs.newBuilder().setCode(GameError.RPC_TIMEOUT.getCode()).build();
        }
    }

    /** {@link ChatRpcCmd.CHAT_READ_RQ}(9407)：强类型调用，解包 ChatReadRs（错误码兜底 + 硬超时内建，永不返回 null） */
    public ChatReadRs chatRead(long roleId, ChatReadRq rq) {
        try {
            RpcRequest request = pack(ChatRpcCmd.CHAT_READ_RQ, roleId, rq);
            RpcResponse rpcRs = PmFuture.await(runtime.invoke(chatReadHandle, request), HARD_TIMEOUT_MS, MS);
            ChatReadRs rs = parseBody(rpcRs, ChatReadRs.parser());
            if (rs != null) {
                return rs;
            }
            return ChatReadRs.newBuilder().setCode(errorCodeOf(rpcRs)).build();
        } catch (Throwable t) {
            // 超时 / 调用失败：兜底折算 RPC_TIMEOUT，但必须留痕（否则只剩 Rs.code=101，排障无线索）
            LOG.warn("ChatRpcCmd.CHAT_READ_RQ 调用失败（超时 / 无可用节点 / 传输层异常）, 兜底 code=RPC_TIMEOUT(101)", t);
            return ChatReadRs.newBuilder().setCode(GameError.RPC_TIMEOUT.getCode()).build();
        }
    }

    /** {@link ChatRpcCmd.CHAT_BLOCK_RQ}(9409)：强类型调用，解包 ChatBlockRs（错误码兜底 + 硬超时内建，永不返回 null） */
    public ChatBlockRs chatBlock(long roleId, ChatBlockRq rq) {
        try {
            RpcRequest request = pack(ChatRpcCmd.CHAT_BLOCK_RQ, roleId, rq);
            RpcResponse rpcRs = PmFuture.await(runtime.invoke(chatBlockHandle, request), HARD_TIMEOUT_MS, MS);
            ChatBlockRs rs = parseBody(rpcRs, ChatBlockRs.parser());
            if (rs != null) {
                return rs;
            }
            return ChatBlockRs.newBuilder().setCode(errorCodeOf(rpcRs)).build();
        } catch (Throwable t) {
            // 超时 / 调用失败：兜底折算 RPC_TIMEOUT，但必须留痕（否则只剩 Rs.code=101，排障无线索）
            LOG.warn("ChatRpcCmd.CHAT_BLOCK_RQ 调用失败（超时 / 无可用节点 / 传输层异常）, 兜底 code=RPC_TIMEOUT(101)", t);
            return ChatBlockRs.newBuilder().setCode(GameError.RPC_TIMEOUT.getCode()).build();
        }
    }

    /** {@link ChatRpcCmd.CHAT_BLOCK_LIST_RQ}(9411)：强类型调用，解包 ChatBlockListRs（错误码兜底 + 硬超时内建，永不返回 null） */
    public ChatBlockListRs chatBlockList(long roleId, ChatBlockListRq rq) {
        try {
            RpcRequest request = pack(ChatRpcCmd.CHAT_BLOCK_LIST_RQ, roleId, rq);
            RpcResponse rpcRs = PmFuture.await(runtime.invoke(chatBlockListHandle, request), HARD_TIMEOUT_MS, MS);
            ChatBlockListRs rs = parseBody(rpcRs, ChatBlockListRs.parser());
            if (rs != null) {
                return rs;
            }
            return ChatBlockListRs.newBuilder().setCode(errorCodeOf(rpcRs)).build();
        } catch (Throwable t) {
            // 超时 / 调用失败：兜底折算 RPC_TIMEOUT，但必须留痕（否则只剩 Rs.code=101，排障无线索）
            LOG.warn("ChatRpcCmd.CHAT_BLOCK_LIST_RQ 调用失败（超时 / 无可用节点 / 传输层异常）, 兜底 code=RPC_TIMEOUT(101)", t);
            return ChatBlockListRs.newBuilder().setCode(GameError.RPC_TIMEOUT.getCode()).build();
        }
    }

    private static RpcRequest pack(int cmdId, long roleId, Message rq) {
        RpcRequest.Builder builder = RpcRequest.newBuilder()
                .setCmdId(cmdId)
                .setRoleId(roleId);
        TransportBody.write(builder, rq);
        com.google.protobuf.Descriptors.FieldDescriptor route =
                rq.getDescriptorForType().findFieldByName("route_meta");
        if (route != null && rq.hasField(route)
                && rq.getField(route) instanceof org.playmore.common.transport.proto.RpcRouteMeta meta) {
            builder.setRouteMeta(meta);
        }
        return builder.build();
    }

    private static <Rs extends Message> Rs parseBody(RpcResponse rpcRs, Parser<Rs> parser) {
        ByteString body = TransportBody.of(rpcRs);
        if (body.isEmpty()) {
            return null;
        }
        try {
            return parser.parseFrom(body);
        } catch (InvalidProtocolBufferException e) {
            // 坏包按错误码兜底（与空体同路），不向调用方抛传输层异常
            return null;
        }
    }

    private static int errorCodeOf(RpcResponse rpcRs) {
        return rpcRs.getCode() != 0 ? rpcRs.getCode() : GameError.SERVER_EXCEPTION.getCode();
    }
}
