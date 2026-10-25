package org.playmore.api.rpc.dispatch;

import io.vertx.core.Future;
import org.junit.After;
import org.junit.Test;
import org.playmore.common.constant.SocketStatus;
import org.playmore.common.transport.TransportCmd;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * {@link RpcCmdRouter}：closeStatus 归一化（D4）+ 「归一化 → 查表 → 投递」分发契约。
 */
public class RpcCmdRouterTest {

    @After
    public void restoreDefaultTable() {
        RpcCmdRouter.install(CmdDispatchTable.frameworkOnly());
    }

    // ==================== normalize ====================

    @Test
    public void shouldPassThroughBusinessMessage() {
        RpcRequest request = RpcRequest.newBuilder().setCmdId(1101).setRoleId(10001).build();
        assertSame("closeStatus=0 的业务消息应原样透传", request, RpcCmdRouter.normalize(request));
    }

    @Test
    public void shouldMapClientClosingToTransportCmd() {
        RpcRequest request = RpcRequest.newBuilder()
                .setCmdId(0)
                .setCloseStatus(SocketStatus.CLIENT_CLOSING)
                .setRoleId(10001)
                .build();

        RpcRequest normalized = RpcCmdRouter.normalize(request);

        assertEquals(TransportCmd.CLIENT_CLOSING_NTF, normalized.getCmdId());
        assertEquals(0, normalized.getCloseStatus());
        assertEquals("roleId 等业务字段应保留", 10001, normalized.getRoleId());
    }

    @Test
    public void shouldMapGatewayClosingToTransportCmd() {
        RpcRequest request = RpcRequest.newBuilder()
                .setCmdId(0)
                .setCloseStatus(SocketStatus.GATEWAY_SERVER_CLOSING)
                .setFromServerId(7)
                .build();

        RpcRequest normalized = RpcCmdRouter.normalize(request);

        assertEquals(TransportCmd.GATEWAY_OFFLINE_NTF, normalized.getCmdId());
        assertEquals(0, normalized.getCloseStatus());
        assertEquals(7, normalized.getFromServerId());
    }

    @Test
    public void shouldDropUnknownCloseStatus() {
        RpcRequest request = RpcRequest.newBuilder().setCloseStatus(99).build();
        assertNull("未知 closeStatus 应告警后丢弃", RpcCmdRouter.normalize(request));
    }

    // ==================== 分发 ====================

    @Test
    public void shouldDispatchToRegisteredTarget() {
        RecordingHook hook = new RecordingHook(1101);
        RpcCmdRouter.install(CmdDispatchTable.builder().hook(hook).build());

        RpcCmdRouter.route(RpcRequest.newBuilder().setCmdId(1101).setRoleId(10001).build());

        assertEquals(1, hook.castCount);
        assertEquals(10001, hook.lastRequest.getRoleId());
    }

    @Test
    public void closeStatusMessageShouldReachNormalizedCmdTarget() {
        RecordingHook hook = new RecordingHook(TransportCmd.CLIENT_CLOSING_NTF);
        RpcCmdRouter.install(CmdDispatchTable.builder().hook(hook).build());

        RpcCmdRouter.route(RpcRequest.newBuilder()
                .setCloseStatus(SocketStatus.CLIENT_CLOSING)
                .setRoleId(10001)
                .build());

        assertEquals("控制面消息归一化后应走与业务消息同一张分发表", 1, hook.castCount);
    }

    @Test
    public void unknownCmdShouldFailCallInsteadOfThrowing() {
        Future<RpcResponse> result = RpcCmdRouter.call(RpcRequest.newBuilder().setCmdId(4242).build());
        assertTrue(result.failed());
    }

    @Test
    public void unknownCloseStatusShouldFailCall() {
        Future<RpcResponse> result = RpcCmdRouter.call(RpcRequest.newBuilder().setCloseStatus(99).build());
        assertTrue(result.failed());
    }

    /**
     * 记录调用的假目标（钩子形态，避免测试依赖 Vert.x EventBus）。
     */
    private static final class RecordingHook implements RpcDispatchHook {

        private final int cmdId;
        private int castCount;
        private RpcRequest lastRequest;

        private RecordingHook(int cmdId) {
            this.cmdId = cmdId;
        }

        @Override
        public int cmdId() {
            return cmdId;
        }

        @Override
        public String name() {
            return "test-recording";
        }

        @Override
        public void cast(RpcRequest request) {
            castCount++;
            lastRequest = request;
        }

        @Override
        public Future<RpcResponse> call(RpcRequest request) {
            lastRequest = request;
            return Future.succeededFuture(RpcResponse.newBuilder().setCode(0).build());
        }
    }
}
