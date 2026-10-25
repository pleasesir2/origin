package org.playmore.api.rpc.dispatch;

import io.vertx.core.Future;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * cmd 分发目标 —— {@link RpcCmdRouter} 查表后唯一要调用的东西（doc/refactor/48 §6.1，P2）。
 * <p>
 * 本接口是表结构查询<b>终点</b>：由 {@code HandlerRoute.bind(RpcHandlerBinding)} 在启动期生成，
 * {@code RpcCmdRouter} 在运行期虚调用；Router 不关心 target 具体类型、也不保存路由字符串 ——
 * 「Route 是启动期绑定器，Target 是运行期执行位置」。
 * <p>
 * 现有实现，覆盖「先框架直通、再业务 cmd」的完整语义：
 * <ul>
 *   <li>{@link RpcDispatchHook}：框架直通（如 EventBus 转发），payload 不是业务 pb，
 *       目标由载荷自身决定，在传输线程上就地处理；</li>
 *   <li>{@link EventBusCmdHandlerTarget}：业务 cmd，投递 {@code RpcCmdEnvelope}
 *       到目标 Actor / Verticle 线程执行；</li>
 *   <li>{@link VirtualCmdHandlerTarget}：业务 cmd，提交到有界虚拟线程执行域
 *       （Actor 无关 Handler，显式 opt-in）。</li>
 * </ul>
 * 三者放进同一张 {@link CmdDispatchTable}，使传输线程上每条消息只查一次表 ——
 * 而不是「先 if 一遍框架钩子、再查业务表」的顺序判断链。
 * <p>
 * 职责不包括：Handler 的构造与生命周期（统一由 {@code RpcCmdExecutor} 经
 * {@link RpcHandlerBinding} 承担，禁止调用方自己 new Handler）、
 * 请求 closeStatus 归一化（Router 前置完成）。
 * <p>
 * <b>线程约束</b>：两个方法都在 gRPC event-loop 上调用，禁止阻塞、禁止业务逻辑
 * （广播直通除外）。
 * <p>
 * call 的错误映射建议（{@code RpcCmdRouter.call} 统一处理）：
 * <ul>
 *   <li>target 实现内部已知错误（地址缺后缀、非 call-capable）→ failed Future；</li>
 *   <li>Result.returnType == ReturnType.ERROR 且 body 为 Throwable → failed Future（透传异常）；</li>
 *   <li>ReturnType.ERROR 且 body 非 Throwable / null → failed Future（封装未知错误）。</li>
 * </ul>
 *
 * @author zhangpeng
 */
public interface RpcDispatchTarget {

    /**
     * fire-and-forget 路径（gRPC Cast / Broadcast）。
     * <p>
     * immediate reject（如虚拟执行域过载）允许同步抛异常向上传播，
     * 使 ACK_ONLY Provider 返回 non-OK gRPC Status。
     *
     * @param request 已归一化的请求
     */
    void cast(RpcRequest request);

    /**
     * request/reply 路径（gRPC Call）。
     *
     * @param request 已归一化的请求
     * @return 应答 Future（不得返回 null；超载返回 busy 响应的 succeeded Future）
     */
    Future<RpcResponse> call(RpcRequest request);
}
