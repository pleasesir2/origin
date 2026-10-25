package org.playmore.account.service;

import com.google.protobuf.ByteString;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import com.google.protobuf.Message;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.exception.GameError;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.ChatBlockListRq;
import org.playmore.common.transport.proto.ChatBlockListRs;
import org.playmore.common.transport.proto.ChatBlockRq;
import org.playmore.common.transport.proto.ChatBlockRs;
import org.playmore.common.transport.proto.RpcChatServiceClient;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;
import org.playmore.common.util.PmFuture;

import java.util.concurrent.TimeUnit;

/**
 * 私聊黑名单 GM 管理服务（docs/refactor/45 §9.1）。
 * <p>
 * 经 {@code RpcChatService.Call}（AccountToChat consumer）+ {@link ChatRpcCmd} 直调 chat，
 * {@code by_gm=true}（跳过上限校验 + 审计标记）。跑在 HTTP 虚拟线程上下文，
 * 与 {@link GroovyScriptService} 同款 {@code PmFuture.await} 范式。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class ChatBlockAdminService {

    /** op 常量（与 chat 契约一致：1=add 2=remove 3=clear） */
    public static final int OP_ADD = 1;
    public static final int OP_REMOVE = 2;
    public static final int OP_CLEAR = 3;

    /** consumer 配置 timeout=3000 之上的双保险 */
    private static final long CALL_TIMEOUT_MS = 3000L;

    private final RpcChatServiceClient chatService;

    @Inject
    public ChatBlockAdminService(RpcChatServiceClient chatService) {
        this.chatService = chatService;
    }

    private RpcResponse callChat(int cmdId, long roleId, Message rq) {
        RpcRequest.Builder builder = RpcRequest.newBuilder()
                .setCmdId(cmdId)
                .setRoleId(roleId);
        TransportBody.write(builder, rq);
        return PmFuture.await(chatService.call(builder.build()), CALL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    /** 查询玩家黑名单列表 */
    public JsonObject list(long roleId, int limit) {
        try {
            ChatBlockListRq rq = ChatBlockListRq.newBuilder()
                    .setRoleId(roleId)
                    .setLimit(Math.max(limit, 1))
                    .build();
            RpcResponse rpcRs = callChat(ChatRpcCmd.CHAT_BLOCK_LIST_RQ, roleId, rq);
            ByteString body = TransportBody.of(rpcRs);
            if (body.isEmpty()) {
                int code = rpcRs.getCode() != 0 ? rpcRs.getCode() : GameError.SERVER_EXCEPTION.getCode();
                return new JsonObject().put("code", code).put("entries", new JsonArray());
            }
            ChatBlockListRs rs = ChatBlockListRs.parseFrom(body);
            JsonArray entries = new JsonArray();
            for (var e : rs.getEntriesList()) {
                entries.add(new JsonObject()
                        .put("roleId", String.valueOf(e.getRoleId()))
                        .put("name", e.getName())
                        .put("blockTime", e.getBlockTime()));
            }
            log.info("[gm-block-list] roleId={}, code={}, count={}", roleId, rs.getCode(), entries.size());
            return new JsonObject()
                    .put("code", rs.getCode())
                    .put("limit", rs.getLimit())
                    .put("entries", entries);
        } catch (Exception e) {
            log.error("[gm-block-list] 查询失败 roleId={}", roleId, e);
            return new JsonObject().put("code", GameError.RPC_TIMEOUT.getCode())
                    .put("message", "chat 服务调用失败: " + e.getMessage());
        }
    }

    /** 拉黑（GM 强制添加） */
    public JsonObject add(long roleId, long targetRoleId, String targetName, String operator) {
        return mutate(OP_ADD, roleId, targetRoleId, targetName, operator);
    }

    /** 解除拉黑（GM 强制解除） */
    public JsonObject remove(long roleId, long targetRoleId, String operator) {
        return mutate(OP_REMOVE, roleId, targetRoleId, "", operator);
    }

    /** 清空（GM 处置） */
    public JsonObject clear(long roleId, String operator) {
        return mutate(OP_CLEAR, roleId, 0L, "", operator);
    }

    private JsonObject mutate(int op, long roleId, long targetRoleId, String targetName, String operator) {
        try {
            ChatBlockRq rq = ChatBlockRq.newBuilder()
                    .setRoleId(roleId)
                    .setTargetRoleId(targetRoleId)
                    .setOp(op)
                    .setTargetName(targetName == null ? "" : targetName)
                    .setByGm(true)
                    .setOperator(operator == null || operator.isBlank() ? "gm" : operator)
                    .build();
            RpcResponse rpcRs = callChat(ChatRpcCmd.CHAT_BLOCK_RQ, roleId, rq);
            ByteString body = TransportBody.of(rpcRs);
            if (body.isEmpty()) {
                int code = rpcRs.getCode() != 0 ? rpcRs.getCode() : GameError.SERVER_EXCEPTION.getCode();
                return new JsonObject().put("code", code)
                        .put("targetRoleId", String.valueOf(targetRoleId))
                        .put("op", op);
            }
            ChatBlockRs rs = ChatBlockRs.parseFrom(body);
            log.info("[gm-block] op={} roleId={} target={} operator={} code={} total={}",
                    op, roleId, targetRoleId, operator, rs.getCode(), rs.getTotal());
            return new JsonObject()
                    .put("code", rs.getCode())
                    .put("targetRoleId", String.valueOf(rs.getTargetRoleId()))
                    .put("op", rs.getOp())
                    .put("total", rs.getTotal())
                    .put("limit", rs.getLimit());
        } catch (Exception e) {
            log.error("[gm-block] 变更失败 op={} roleId={} target={}", op, roleId, targetRoleId, e);
            return new JsonObject().put("code", GameError.RPC_TIMEOUT.getCode())
                    .put("message", "chat 服务调用失败: " + e.getMessage());
        }
    }
}
