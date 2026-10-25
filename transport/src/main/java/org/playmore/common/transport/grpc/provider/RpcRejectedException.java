package org.playmore.common.transport.grpc.provider;

/**
 * RPC 请求未准入异常（doc/refactor/48 §6.5.2，transport 层契约）。
 * <p>
 * 「本进程<b>未接受</b>该请求」（执行域过载 / 停机 drain 中的立即拒绝）必须与
 * 「已接受后异步失败」区分：前者同步抛出，传播到 Provider 承接内核
 * （{@link GrpcProviderCallRuntime}）映射为 {@code UNAVAILABLE} gRPC Status，
 * 调用方可据此重试或降级；后者只能观测。
 * <p>
 * 定义在 transport（而非 api）的原因：承接内核在 transport 层做异常→Status 映射，
 * 不能反向依赖 api；api 侧的 {@code RpcDispatchRejectedException} 继承本类，
 * 使 transport 在不认识具体子类的前提下完成映射。
 *
 * @author playmore
 */
public class RpcRejectedException extends RuntimeException {

    /** 拒绝原因（固定低基数：overload / draining） */
    private final String reason;

    public RpcRejectedException(String reason) {
        super("请求被执行域立即拒绝: " + reason);
        this.reason = reason;
    }

    public String reason() {
        return reason;
    }
}
