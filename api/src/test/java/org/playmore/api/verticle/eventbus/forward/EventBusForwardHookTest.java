package org.playmore.api.verticle.eventbus.forward;

import org.junit.Test;
import org.playmore.api.rpc.dispatch.CmdDispatchTable;
import org.playmore.api.rpc.dispatch.RpcDispatchHook;
import org.playmore.api.rpc.dispatch.RpcDispatchHooks;
import org.playmore.common.transport.EventBusForwardCmd;
import org.playmore.common.transport.proto.RpcRequest;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * {@link EventBusForwardHook}：作为框架内置直通钩子被每个服务的分发表自动带上。
 */
public class EventBusForwardHookTest {

    @Test
    public void shouldInterceptForwardCmdOnly() {
        assertEquals(EventBusForwardCmd.EVENT_BUS_FORWARD_RQ, EventBusForwardHook.INSTANCE.cmdId());
    }

    @Test
    public void shouldBeRegisteredAsBuiltInHook() {
        boolean found = false;
        for (RpcDispatchHook hook : RpcDispatchHooks.all()) {
            if (hook == EventBusForwardHook.INSTANCE) {
                found = true;
            }
        }
        assertTrue("EventBus 直通必须在框架内置钩子清单里（否则新服务要各自接线）", found);
    }

    @Test
    public void shouldBeReachableFromAnyServiceTable() {
        CmdDispatchTable table = CmdDispatchTable.frameworkOnly();
        assertSame(EventBusForwardHook.INSTANCE, table.get(EventBusForwardCmd.EVENT_BUS_FORWARD_RQ));
    }

    @Test
    public void castWithoutPayloadShouldBeRejectedNotThrown() {
        // 无合法 payload 时 Dispatcher 内部 reject 并打指标，不得把异常抛回 gRPC 线程
        EventBusForwardHook.INSTANCE.cast(RpcRequest.newBuilder()
                .setCmdId(EventBusForwardCmd.EVENT_BUS_FORWARD_RQ)
                .build());
    }
}
