package org.playmore.api.rpc.dispatch;

import org.playmore.common.transport.grpc.provider.RpcRejectedException;

/**
 * cast 立即拒绝异常（doc/refactor/48 §6.5.2，P3）。
 * <p>
 * {@code VirtualCmdHandlerTarget#cast} 在执行域<b>立即拒绝</b>（overload / draining）时
 * 同步抛出，向上传播到 Provider 承接内核映射为 {@code UNAVAILABLE} gRPC Status ——
 * 「本进程未接受该请求」必须与「已接受后异步失败」（fire-and-forget 观测语义）区分开。
 * <p>
 * 继承 transport 层的 {@link RpcRejectedException}：承接内核在 transport 做异常→Status
 * 映射（不能反向依赖 api），api 侧子类使 transport 无需认识具体类型即可完成映射。
 * <p>
 * 只用于 immediate reject；已开始或已排队的任务执行失败不抛本异常。
 *
 * @author playmore
 */
public class RpcDispatchRejectedException extends RpcRejectedException {

    public RpcDispatchRejectedException(String reason) {
        super(reason);
    }
}
