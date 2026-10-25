package org.playmore.api.rpc.dispatch;

import io.vertx.core.Future;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.RpcMetric;
import org.playmore.common.config.AppConfig;
import org.playmore.common.constant.SocketStatus;
import org.playmore.common.transport.TransportCmd;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * 全服务通用的 RPC 命令路由器 —— 各服务 Sink（继承 {@link AbstractRpcCommandSink} 的
 * {@code GameMessageSinkImpl} / {@code ChatMessageSinkImpl} / 未来任何服务）对
 * {@link RpcRequest} 的唯一分发入口（doc/refactor/48 §3.3）。
 * <p>
 * 每条消息只有三步，且都不含业务逻辑：
 * <ol>
 *   <li>{@link #normalize(RpcRequest)}：{@code closeStatus} → 普通 cmdId（D4）。
 *       {@code closeStatus == 0} 的绝大多数消息在这里只付出一次 int 判断，原样透传；</li>
 *   <li>{@link CmdDispatchTable#get(int)}：一次零装箱查表拿到<b>最终分发目标</b>
 *       （启动期由 {@code HandlerRoute.bind(...)} 生成的 {@link RpcDispatchTarget}，
 *       EventBus 投递 / 虚拟线程执行 / 框架直通，Router 不做 target 类型分支）；</li>
 *   <li>{@code target.cast/call}：虚调用执行。</li>
 * </ol>
 * <p>
 * <b>改造前后</b>：原先每个服务各写一份静态路由器，形态是
 * 「{@code EventBusForwardHook} if → normalize → {@code AppContext.getBean(dispatcher)}
 * → 装箱查 handlerMap → 字符串查 HandlerRouteRegistry」，共 4 次查找 + 一次 Guice 取 bean，
 * 且新服务必须照抄整段。现在收敛为一次查表，接入一个新服务只需装一张分发表。
 * <p>
 * <b>为什么是静态的</b>：一个进程就是一个服务，分发表全局唯一。静态省掉传输线程上每条消息
 * 一次 {@code AppContext.getBean}（Guice 取单例仍要走 map 查找与作用域判断）。
 * <p>
 * <b>缺省表</b>：未安装业务分发表时为 {@link CmdDispatchTable#frameworkOnly()} ——
 * 新服务即便没接 {@code @CmdHandler}，EventBus 直通转发也是通的。
 *
 * @author zhangpeng
 */
public final class RpcCmdRouter {

    private static final Logger log = LogManager.getLogger(RpcCmdRouter.class);

    /**
     * 启动期安装，运行期只读（整表替换，不原地改）。
     */
    private static volatile CmdDispatchTable table = CmdDispatchTable.frameworkOnly();

    private RpcCmdRouter() {
    }

    /**
     * 安装本服务的分发表（启动期由 {@code AbstractRpcDispatcherComponent} 调用）。
     *
     * @param dispatchTable 冻结分发表
     */
    public static void install(CmdDispatchTable dispatchTable) {
        table = dispatchTable;
        log.info("RpcCmdRouter 分发表已安装: 共 {} 条（框架直通 {} + 业务 cmd {}）",
                dispatchTable.size(), dispatchTable.hookCount(), dispatchTable.handlerCount());
    }

    /**
     * 当前分发表（监控 / 测试用）。
     */
    public static CmdDispatchTable table() {
        return table;
    }

    /**
     * 分发 RpcRequest（gRPC Cast / Broadcast，fire-and-forget）。
     *
     * @param request 原始 RPC 请求
     */
    public static void route(RpcRequest request) {
        RpcRequest normalized = normalize(request);
        if (normalized == null) {
            return;
        }
        int cmdId = normalized.getCmdId();
        RpcDispatchTarget target = table.get(cmdId);
        if (target == null) {
            log.warn("未找到 cmdId: {} 对应的分发目标, roleId: {}", cmdId, normalized.getRoleId());
            MetricsManager.increment(RpcMetric.ROUTER_UNKNOWN_CMD, "mode", "cast");
            return;
        }
        target.cast(normalized);
    }

    /**
     * 分发 RpcRequest（gRPC Call，需要应答）。
     *
     * @param request 原始 RPC 请求
     * @return 应答 Future
     */
    public static Future<RpcResponse> call(RpcRequest request) {
        RpcRequest normalized = normalize(request);
        if (normalized == null) {
            return Future.failedFuture("未知的关闭状态: " + request.getCloseStatus());
        }
        int cmdId = normalized.getCmdId();
        RpcDispatchTarget target = table.get(cmdId);
        if (target == null) {
            log.error("未找到 cmdId: {} 对应的分发目标, roleId: {}", cmdId, normalized.getRoleId());
            MetricsManager.increment(RpcMetric.ROUTER_UNKNOWN_CMD, "mode", "call");
            return Future.failedFuture("未找到 cmdId: " + cmdId + " 对应的分发目标");
        }
        return target.call(normalized);
    }

    /**
     * 接收侧归一化（D4）：{@code closeStatus != 0} 的传输控制面消息映射成普通 cmdId。
     * <p>
     * 不改 proto、不改 gateway 发送侧 —— 只在接收侧把第二套判别字段收敛掉，
     * 使断线 / 网关下线也走与业务消息完全一致的「查表 → 投递」路径。
     *
     * @param request 原始 RPC 请求
     * @return 归一化后的请求（未知 closeStatus 打告警 + 指标后丢弃，返回 null）
     */
    public static RpcRequest normalize(RpcRequest request) {
        int closeStatus = request.getCloseStatus();
        if (closeStatus == 0) {
            return request;
        }
        Integer cmdId = switch (closeStatus) {
            case SocketStatus.CLIENT_CLOSING -> TransportCmd.CLIENT_CLOSING_NTF;
            case SocketStatus.GATEWAY_SERVER_CLOSING -> TransportCmd.GATEWAY_OFFLINE_NTF;
            default -> null;
        };
        if (cmdId == null) {
            log.warn("未知的关闭状态: {}, roleId: {}, fromServerId: {}", closeStatus,
                    request.getRoleId(), request.getFromServerId());
            MetricsManager.increment(RpcMetric.ROUTER_UNKNOWN_CLOSE_STATUS, "status", String.valueOf(closeStatus));
            return null;
        }
        // 归一化为普通 cmd 消息：替换 cmdId 并清掉 closeStatus，后续走标准路由
        return request.toBuilder().setCmdId(cmdId).setCloseStatus(0).build();
    }
}
