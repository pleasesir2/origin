package org.playmore.game.rpc;

import com.google.protobuf.InvalidProtocolBufferException;
import io.vertx.core.Future;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.config.AppContext;
import org.playmore.api.rpc.dispatch.RpcDispatchHook;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.RpcMetric;
import org.playmore.common.transport.ChatRpcCmd;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.ChatBroadcastRq;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;
import org.playmore.game.domain.logic.playerservice.chat.ChatFanoutIndex;

/**
 * chat → game 聊天广播的 game 侧服务私有直通钩子（用户裁决 2026-10-18）。
 * <p>
 * <b>归并背景</b>：聊天广播从独立 gRPC 方法 {@code RpcGameService/ChatBroadcast}
 * 归并进通用 {@code Cast(RpcRequest)} 通道（{@code cmd_id = CHAT_BROADCAST_RQ(9413)}，
 * {@code body = ChatBroadcastRq}）。归并后一度经 {@code @CmdHandler(route=ops)}
 * 中转，评审裁决：fanout 只是纯内存入队，多一层执行域转发没有必要——改回
 * <b>gRPC 传输线程就地执行</b>，与归并前形态一致。
 * <p>
 * <b>为什么是 {@link RpcDispatchHook} 而不是 {@code @CmdHandler}</b>（判据
 * {@code RpcDispatchHook} javadoc 三条全中）：
 * <ul>
 *   <li>payload 是转发信封（{@code ChatBroadcastRq}：ck + 已序列化下行体）而非业务 pb；</li>
 *   <li>后续扇出目标由频道索引内容决定，不依赖命名路由；</li>
 *   <li>必须在传输线程上就地完成——{@code RpcDispatchTarget} 线程约束注释
 *       「禁止阻塞、禁止业务逻辑（<b>广播直通除外</b>）」即为此类场景保留；
 *       fanout 只做 lane 队列 O(1) offer，重活在独立 lane 线程，不阻塞 event-loop。</li>
 * </ul>
 * <p>
 * <b>接线</b>：{@code GameRpcDispatcherComponent.customize(builder)} 经
 * {@code builder.hook(...)} 注册为<b>服务私有</b>钩子（仅 game 分发表生效，
 * chat / gateway / account 不受影响）；cmdId 冲突在分发表构建期 fail-fast。
 * 9413 已在 {@code ProtocolMessages} 注册，传输层 DEBUG 体日志（EnvelopeBodyLog）
 * 仍可读出 {@code ChatBroadcastRq{...}} 结构体。
 *
 * @author playmore
 */
@Log4j2
public final class ChatBroadcastHook implements RpcDispatchHook {

    /**
     * 单例（无状态；ChatFanoutIndex 经 AppContext 每次获取，与归并前 GameMessageSinkImpl 同款）。
     */
    public static final ChatBroadcastHook INSTANCE = new ChatBroadcastHook();

    private ChatBroadcastHook() {
    }

    @Override
    public int cmdId() {
        return ChatRpcCmd.CHAT_BROADCAST_RQ;
    }

    @Override
    public String name() {
        return "chat-broadcast";
    }

    /**
     * Cast 直通：解包 {@code ChatBroadcastRq} 喂 {@link ChatFanoutIndex#fanout}。
     * 坏包计 {@code HANDLER_BIND_ERROR} 后丢弃（fire-and-forget 语义，无回包可表达失败）。
     */
    @Override
    public void cast(RpcRequest request) {
        ChatBroadcastRq rq;
        try {
            rq = ChatBroadcastRq.parseFrom(TransportBody.of(request));
        } catch (InvalidProtocolBufferException e) {
            MetricsManager.increment(RpcMetric.HANDLER_BIND_ERROR, "cmdId", String.valueOf(cmdId()));
            log.warn("[chat-broadcast] 坏包丢弃: {}", e.getMessage());
            return;
        }
        // 收包明细（业务层唯一打印点，与 [cs-in] 同格式对账）：只打元数据，
        // 下行体 body 是 NTF 字节（DEBUG 体日志经 EnvelopeBodyLog 反解）
        log.info("[cs-in] 聊天广播: ck={}, mid={}, msgId={}, excludeRole={}, broadcastAll={}, innerCmdId={}",
                rq.getCk(), rq.getMid(), rq.getMsgId(), rq.getExcludeRole(),
                rq.getBroadcastAll(), rq.getCmdId());
        AppContext.getBean(ChatFanoutIndex.class).fanout(rq);
    }

    /**
     * Call 路径不支持：9413 是 fire-and-forget cast 通道，chat 侧只会 {@code cast}。
     */
    @Override
    public Future<RpcResponse> call(RpcRequest request) {
        return Future.failedFuture("chat-broadcast(" + cmdId() + ") 为 fire-and-forget cast 通道，不支持 call");
    }
}