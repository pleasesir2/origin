package org.playmore.game.rpc;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.transport.grpc.execution.RpcExecutionSettings;
import org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain;
import org.playmore.common.util.VertxHolder;

/**
 * game 侧 RPC 虚拟线程执行域组件（doc/refactor/48 §10.5，P4）。
 * <p>
 * 按业务域隔离执行域（禁止全塞一个全局大池）：
 * <ul>
 *   <li><b>game-ops</b>：运维控制面（{@code route="ops"}，Actor 无关 handler），
 *       容量小、快速失败 —— 独立配置于
 *       {@code transport.grpc.virtual-execution.game-ops}；</li>
 *   <li><b>game-login</b>：登录（{@code route="login"}），容量在
 *       {@code transport.grpc.virtual-execution.game-login}
 *       （在途 / 排队）。单服在线上限另见 {@code player.login.max-online}。</li>
 * </ul>
 * 域实例在构造期创建（bind 校验只要求已构造），start 时绑定 Vert.x（timer 域），
 * stop 时 drain（等在途任务完成，最多 {@code shutdown-grace}）。
 * <p>
 * 容量数值是容量规划决策（数据驱动），不在代码里硬编码：
 * ops 默认 {@code max-active=8 / max-queued=64 / max-queue-wait=50ms / shutdown-grace=5s}
 * 只是初始建议，按下游容量与压测结果调整配置文件。
 *
 * @author playmore
 */
@AutoBind
public class GameRpcVirtualExecutionComponent implements ComponentLifecycle {

    private static final Logger log = LogManager.getLogger(GameRpcVirtualExecutionComponent.class);

    /** ops 控制面执行域（route="ops" 的 Actor 无关 handler） */
    private final RpcVirtualExecutionDomain opsDomain =
            new RpcVirtualExecutionDomain(RpcExecutionSettings.load("transport.grpc.virtual-execution.game-ops"));

    private final RpcVirtualExecutionDomain loginDomain =
            new RpcVirtualExecutionDomain(RpcExecutionSettings.load("transport.grpc.virtual-execution.game-login"));

    @Override
    public String name() {
        return "game-rpc-virtual-execution";
    }

    public RpcVirtualExecutionDomain loginDomain() {
        return loginDomain;
    }

    /** ops 执行域（{@code GameHandlerRoutes.ops(...)} 绑定用） */
    public RpcVirtualExecutionDomain opsDomain() {
        return opsDomain;
    }

    @Override
    public void start() {
        opsDomain.start(VertxHolder.vertx);
        loginDomain.start(VertxHolder.vertx);
        log.info("game-ops 虚拟执行域已启动: active={}, queued={}; game-login 虚拟执行域已启动: active={}, queued={}",
                opsDomain.activeCount(), opsDomain.queuedCount(), loginDomain.activeCount(), loginDomain.queuedCount());
    }

    @Override
    public void stop() {
        opsDomain.shutdown();
        loginDomain.shutdown();
        log.info("game-ops 虚拟执行域已停止");
    }
}
