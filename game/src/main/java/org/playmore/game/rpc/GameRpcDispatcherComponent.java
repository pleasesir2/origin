package org.playmore.game.rpc;

import com.google.inject.Inject;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.rpc.dispatch.AbstractRpcDispatcherComponent;
import org.playmore.api.rpc.dispatch.CmdDispatchTable;
import org.playmore.api.rpc.route.HandlerRoute;
import org.playmore.common.component.AutoBind;
import org.playmore.game.rpc.route.GameHandlerRoutes;

import java.util.List;

/**
 * game 的 RPC 命令分发器组件。
 * <p>
 * routes 决定 game 侧全部业务 cmd 的执行域：
 * <ul>
 *   <li>{@code player} / {@code player-transient}：EventBus → PlayerActor
 *       （激活服务保证按需拉起，组件启动即可注册）；</li>
 *   <li>{@code ops}：game-ops 有界虚拟线程执行域（doc/refactor/48 §10.1，P4 ——
 *       Actor 无关控制面 handler 直接执行，原 OpsActor 壳删除），
 *       执行域由 {@link GameRpcVirtualExecutionComponent} 管理生命周期；</li>
 *   <li>{@code login}：仍由 {@code LoginVerticleDeployer} 在 deployVerticle
 *       成功回调里注册（P5 迁移需先补并发 characterization tests，doc/48 §10.4）。</li>
 * </ul>
 *
 * @author playmore
 */
@AutoBind
public class GameRpcDispatcherComponent extends AbstractRpcDispatcherComponent {

    private static final Logger log = LogManager.getLogger(GameRpcDispatcherComponent.class);

    private final GameRpcVirtualExecutionComponent virtualExecution;

    @Inject
    public GameRpcDispatcherComponent(GameRpcVirtualExecutionComponent virtualExecution) {
        this.virtualExecution = virtualExecution;
    }

    @Override
    public String name() {
        return "game-rpc-dispatcher";
    }

    @Override
    protected String[] scanPackages() {
        return new String[]{"org.playmore.game"};
    }

    @Override
    protected List<HandlerRoute> routes() {
        return List.of(
                GameHandlerRoutes.player(),
                GameHandlerRoutes.playerTransient(),
                GameHandlerRoutes.login(virtualExecution.loginDomain()),
                GameHandlerRoutes.ops(virtualExecution.opsDomain()));
    }

    /**
     * 服务私有直通钩子：chat → game 聊天广播（{@code cmd=CHAT_BROADCAST_RQ}）
     * gRPC 传输线程就地解包入队 {@link ChatBroadcastHook}，不经 ops 执行域中转
     * （用户裁决 2026-10-18：fanout 是纯内存 O(1) offer，多一层转发没有必要）。
     */
    @Override
    protected void customize(CmdDispatchTable.Builder builder) {
        builder.hook(ChatBroadcastHook.INSTANCE);
    }
}
