package org.playmore.game.component.transport;

import org.playmore.api.rpc.dispatch.AbstractRpcCommandSink;
import org.playmore.common.transport.grpc.sink.RpcGameServiceSink;

/**
 * {@link RpcGameServiceSink} 的 Game 侧实现 —— Provider 接入口。
 * <p>
 * 通用 {@code cast/call(RpcRequest)} 由基类 {@link AbstractRpcCommandSink} 收敛为
 * final 公共入口（统一经 {@code RpcCmdRouter}：closeStatus 归一化 → 查冻结分发表 →
 * 框架直通就地处理 / 业务 cmd 分发到目标执行域），子类不再自行实现。
 * 分发表由 {@code GameRpcDispatcherComponent} 在启动期安装。
 * <p>
 * chat → game 聊天广播已归并进 Cast 通道（用户裁决 2026-10-18）：
 * {@code cmd_id = ChatRpcCmd.CHAT_BROADCAST_RQ}，由
 * {@code org.playmore.game.rpc.ChatBroadcastHook}（RpcDispatchHook 直通钩子，
 * 传输线程就地执行）解包后喂 {@code ChatFanoutIndex.fanout}。
 * <p>
 * 绑定：{@code GameModule.configure() → bind(RpcGameServiceSink.class).to(GameMessageSinkImpl.class)}
 *
 * @author zhangpeng
 */
public class GameMessageSinkImpl extends AbstractRpcCommandSink implements RpcGameServiceSink {

}