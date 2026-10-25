package org.playmore.api.rpc;

import org.playmore.common.transport.proto.RpcRequest;

/**
 * RPC 命令信封 —— 跨线程投递的不可变载体。
 * <p>
 * <b>为什么需要信封而不是直接传 handler</b>：改造前 gRPC event-loop 上
 * {@code newInstance()} 出 handler 并把<b>可变 handler 对象</b>经 {@code InJvmMessageCodec}
 * （零拷贝＝直接传引用）投给 PlayerActor 虚拟线程，跨线程共享可变状态。
 * 改为投递不可变信封（proto 不可变 + int 元数据）后：
 * <ul>
 *   <li>跨线程的只有不可变数据，正确性不再只依赖 EventBus 的 happens-before；</li>
 *   <li>handler 构造 + OTel span 的成本落在目标 Actor 自己的虚拟线程上
 *       （{@code RpcCmdExecutor.execute}），不占用所有玩家共享的 gRPC event-loop；</li>
 *   <li>mailbox 溢出被丢弃时，日志能打出 cmdId/roleId，而不是 handler 对象的 toString。</li>
 * </ul>
 * <p>
 * {@code rsCmd} 来自注册表元数据（{@code @CmdHandler(rsCmd=...)}），不在 {@link RpcRequest} 里，
 * 故需要信封而不能只传 {@link RpcRequest}。
 *
 * @param rqCmd   请求命令ID
 * @param rsCmd   响应命令ID（注册表元数据）
 * @param request 原始 RPC 请求（不可变 proto）
 * @author playmore
 */
public record RpcCmdEnvelope(int rqCmd, int rsCmd, RpcRequest request) {
}
