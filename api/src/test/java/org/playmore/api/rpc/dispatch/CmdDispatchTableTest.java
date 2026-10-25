package org.playmore.api.rpc.dispatch;

import io.vertx.core.Future;
import org.junit.Test;
import org.playmore.api.rpc.route.EventBusHandlerRoute;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.api.verticle.eventbus.forward.EventBusForwardHook;
import org.playmore.common.transport.EventBusForwardCmd;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * {@link CmdDispatchTable}：框架钩子自动预置、业务 cmd 追加（不感知 target 类型，
 * doc/refactor/48 §6.1）、撞号 / null target fail-fast。
 */
public class CmdDispatchTableTest {

    @Test
    public void frameworkHooksShouldBePreInstalled() {
        CmdDispatchTable table = CmdDispatchTable.frameworkOnly();

        // 新服务什么都没接也应能处理 EventBus 直通转发
        assertSame(EventBusForwardHook.INSTANCE, table.get(EventBusForwardCmd.EVENT_BUS_FORWARD_RQ));
        assertTrue(table.hookCount() >= 1);
        assertNull("未注册的业务 cmd 应查不到", table.get(1101));
    }

    @Test
    public void shouldFailFastWhenBusinessCmdCollidesWithHook() {
        RpcDispatchTarget collide = target(EventBusForwardCmd.EVENT_BUS_FORWARD_RQ, "CollidingHandler");

        // 业务 cmd 抢占框架直通号 = 配置错误，启动期必须崩溃
        assertThrows(IllegalStateException.class, () ->
                CmdDispatchTable.builder().handler(EventBusForwardCmd.EVENT_BUS_FORWARD_RQ,
                        "CollidingHandler", collide));
    }

    @Test
    public void shouldFailFastOnDuplicateBusinessCmd() {
        CmdDispatchTable.Builder builder = CmdDispatchTable.builder();
        builder.handler(1101, "FirstHandler", target(1101, "FirstHandler"));

        assertThrows(IllegalStateException.class, () ->
                builder.handler(1101, "SecondHandler", target(1101, "SecondHandler")));
    }

    @Test
    public void shouldFailFastOnNullTarget() {
        assertThrows(IllegalStateException.class, () ->
                CmdDispatchTable.builder().handler(1101, "NullTargetHandler", null));
    }

    @Test
    public void serviceLocalHookShouldBeQueryable() {
        RpcDispatchHook hook = new RpcDispatchHook() {
            @Override
            public int cmdId() {
                return 7777;
            }

            @Override
            public String name() {
                return "test-local-hook";
            }

            @Override
            public void cast(RpcRequest request) {
            }

            @Override
            public Future<RpcResponse> call(RpcRequest request) {
                return Future.succeededFuture();
            }
        };

        CmdDispatchTable table = CmdDispatchTable.builder().hook(hook).build();

        assertSame(hook, table.get(7777));
    }

    private static RpcDispatchTarget target(int rqCmd, String handlerName) {
        EventBusHandlerRoute route = new EventBusHandlerRoute("test-table-" + rqCmd,
                PlayerEvent.EXC_PLAYER_EVENT, rq -> null, false);
        return route.bind(new RpcHandlerBinding(rqCmd, rqCmd + 1, handlerName,
                CmdDispatchTableTest.TestVoidHandler.class,
                CmdDispatchTableTest.TestVoidHandler::new, null));
    }

    /** 最小具体 void handler（BaseVoidHandler 是抽象类，binding 工厂需要可实例化类型） */
    static class TestVoidHandler extends org.playmore.api.handler.abs.BaseVoidHandler {
        @Override
        protected void action() {
        }
    }
}
