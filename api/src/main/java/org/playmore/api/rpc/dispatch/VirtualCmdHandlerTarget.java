package org.playmore.api.rpc.dispatch;

import io.vertx.core.Future;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.rpc.RpcCmdExecutor;
import org.playmore.common.transport.grpc.execution.RpcSubmission;
import org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * 虚拟线程分发目标：Actor 无关 Handler 在有界虚拟线程执行域中的执行入口
 * （doc/refactor/48 §6.5，P3）。
 * <p>
 * EventLoop 上只提交、不运行 Handler；Handler 在虚拟线程中<b>创建并执行</b>
 * （经 {@link RpcCmdExecutor} 统一生命周期）。该路径没有：
 * {@code RpcCmdEnvelope}、EventBus 地址计算、EventBus codec/header、Actor 部署与 mailbox、
 * 第二次 cmdId 查表、运行期 route 字符串查找 —— 只有一次 EventLoop → virtual thread 跳转。
 * <p>
 * <b>准入语义</b>：
 * <ul>
 *   <li>call：执行域 overload / queue-timeout / draining 时返回
 *       {@code busyResponse}（{@code code = SERVER_IS_BUSY}，gRPC Status 保持 OK）；</li>
 *   <li>cast：immediate reject（overload / draining）同步抛
 *       {@link RpcDispatchRejectedException}（ACK_ONLY Provider 返回 non-OK）；
 *       已排队后 queue-timeout 无法撤销已返回的接受，只能记录观测（fire-and-forget 语义），
 *       需要可靠结果的业务禁止使用 cast，必须使用 call + 幂等键。</li>
 * </ul>
 * 本对象在启动期由 {@code VirtualHandlerRoute.bind(...)} 构建后冻结，不可变、可并发复用。
 *
 * @author playmore
 */
public final class VirtualCmdHandlerTarget implements RpcDispatchTarget {

    private static final Logger log = LogManager.getLogger(VirtualCmdHandlerTarget.class);

    private final RpcHandlerBinding binding;
    private final RpcVirtualExecutionDomain domain;
    private final String serviceTag;
    private final String methodTag;
    /**
     * 启动期构造一次的 busy 响应（不可变 proto，全请求复用，不为每次拒绝 new builder）
     */
    private final RpcResponse busyResponse;

    /**
     * @param binding    冻结的 Handler binding
     * @param domain     有界虚拟线程执行域（由生命周期组件管理）
     * @param serviceTag 服务名（指标低基数标签，如 "game-ops"）
     * @param busyCode   超载业务码（如 {@code GameError.SERVER_IS_BUSY.getCode()}）
     */
    public VirtualCmdHandlerTarget(RpcHandlerBinding binding, RpcVirtualExecutionDomain domain,
                                   String serviceTag, int busyCode) {
        this.binding = binding;
        this.domain = domain;
        this.serviceTag = serviceTag;
        this.methodTag = binding.handlerName();
        this.busyResponse = RpcResponse.newBuilder().setCode(busyCode).build();
    }

    @Override
    public Future<RpcResponse> call(RpcRequest request) {
        if (!binding.callCapable()) {
            return Future.failedFuture("cmdId=" + binding.rqCmd() + " handler=" + binding.handlerName()
                    + " 不支持 RpcResponse call");
        }
        return domain.execute(
                serviceTag,
                methodTag,
                () -> {
                    RpcResponse response = RpcCmdExecutor.execute(binding, request, null);
                    if (response == null) {
                        throw new IllegalStateException(
                                "call-capable handler 返回 null: " + binding.handlerName());
                    }
                    return response;
                },
                () -> busyResponse);
    }

    @Override
    public void cast(RpcRequest request) {
        RpcSubmission admission = domain.submit(
                serviceTag,
                methodTag,
                () -> RpcCmdExecutor.execute(binding, request, null),
                () -> onCastRejected(request));

        if (admission.rejected()) {
            // immediate reject：本进程未接受该请求，同步向上表达失败
            // （rejectCallback 已在 submit 内执行并记录观测，这里补控制流）
            throw new RpcDispatchRejectedException(admission.reason());
        }
    }

    /**
     * cast 拒绝观测回调（immediate 与 queue-timeout 都会到达）。
     * <p>
     * 已 ACK 后的 queue-timeout 无法撤销已返回的接受，只能记录丢弃；
     * 上游周期对账（如 CircuitStateSync）可收敛丢失的 cast。
     */
    private void onCastRejected(RpcRequest request) {
        log.warn("cast 任务被虚拟执行域拒绝（已接受后异步丢弃或立即拒绝的观测副本）: cmdId={}, handler={}, roleId={}",
                binding.rqCmd(), binding.handlerName(), request.getRoleId());
    }
}
