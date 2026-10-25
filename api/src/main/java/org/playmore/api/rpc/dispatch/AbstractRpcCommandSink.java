package org.playmore.api.rpc.dispatch;

import io.vertx.core.Future;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * 通用 RPC 命令 Sink 公共入口（doc/refactor/48 §11.1，P0）。
 * <p>
 * 所有承载「通用 {@code cast/call(RpcRequest)}」契约的服务 Sink 实现继承本类：
 * 统一经 {@link RpcCmdRouter}（closeStatus 归一化 → 一次冻结表查找 → 分发目标），
 * <b>禁止子类 override</b> —— cast/call 是 {@code final} 的，任何服务都无法
 * 再绕过 Router 空转吞消息或伪造成功回包。
 * <pre>{@code
 * public class XxxMessageSinkImpl extends AbstractRpcCommandSink implements RpcXxxServiceSink {
 *     // 只实现强类型方法；cast/call 由基类提供
 * }
 * }</pre>
 * <p>
 * <b>历史教训</b>：chat 曾在子类空实现 cast、伪成功返回默认 {@code RpcResponse}，
 * 导致 {@code EVENT_BUS_FORWARD_RQ} 被吞、未知 cmd call 永远"成功"。
 * 收敛为 final 公共入口后：
 * <ul>
 *   <li>{@code EVENT_BUS_FORWARD_RQ} 正确进入 {@link RpcDispatchHook}；</li>
 *   <li>未知 cmd 的 call 返回 failed Future，不再伪成功；</li>
 *   <li>子类无法再次绕过 Router。</li>
 * </ul>
 * 强类型方法（如 chat 的 publish/history）继续在子类直接实现，不经本类。
 *
 * @author playmore
 */
public abstract class AbstractRpcCommandSink {

    /**
     * 通用 fire-and-forget 入口（gRPC Cast / Broadcast 契约方法）。
     * <p>
     * Router 对未注册 cmdId 打告警并丢弃（fire-and-forget 语义下无回包可表达失败）；
     * 分发目标的 immediate reject（如虚拟执行域过载）以同步异常向上传播，
     * 使 ACK_ONLY Provider 返回 non-OK gRPC Status。
     *
     * @param request 原始 RPC 请求（gRPC EventLoop 上调用，禁止阻塞）
     */
    public final void cast(RpcRequest request) {
        RpcCmdRouter.route(request);
    }

    /**
     * 通用 request/reply 入口（gRPC Call 契约方法）。
     *
     * @param request 原始 RPC 请求（gRPC EventLoop 上调用，禁止阻塞）
     * @return 应答 Future（未知 cmd / 未知 closeStatus 时为 failed Future）
     */
    public final Future<RpcResponse> call(RpcRequest request) {
        return RpcCmdRouter.call(request);
    }
}
