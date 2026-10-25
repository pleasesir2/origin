package org.playmore.chat.component;

import com.google.inject.Singleton;
import org.playmore.api.rpc.dispatch.AbstractRpcCommandSink;
import org.playmore.common.transport.grpc.sink.RpcChatServiceSink;

/**
 * {@link RpcChatServiceSink} 的 Chat 侧实现 —— Provider 接收入口。
 * <p>
 * 通用 {@code cast/call(RpcRequest)} 由基类 {@link AbstractRpcCommandSink} 收敛为
 * final 公共入口（统一经 {@code RpcCmdRouter}：closeStatus 归一化 → 查冻结分发表 →
 * 框架直通就地处理 / 业务 cmd 分发到 {@code VirtualCmdHandlerTarget} 执行 {@code BaseRpcHandler}），
 * 子类不再自行实现。分发表由 {@code ChatRpcDispatcherComponent} 在启动期安装。
 *
 * @author playmore
 */
@Singleton
public class ChatMessageSinkImpl extends AbstractRpcCommandSink implements RpcChatServiceSink {

    /**
     * 游标非法判定（委托 {@link org.playmore.chat.rpc.handler.ChatHistoryRpcHandler#cursorInvalid}，保留包私有测试入口）。
     */
    static boolean cursorInvalid(long sinceMid, long beforeMid) {
        return org.playmore.chat.rpc.handler.ChatHistoryRpcHandler.cursorInvalid(sinceMid, beforeMid);
    }
}
