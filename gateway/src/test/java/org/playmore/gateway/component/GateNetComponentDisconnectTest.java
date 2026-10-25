package org.playmore.gateway.component;

import io.grpc.stub.StreamObserver;
import org.junit.Before;
import org.junit.Test;
import org.playmore.common.msg.ChannelId;
import org.playmore.common.transport.proto.DisconnectReason;
import org.playmore.common.transport.proto.DisconnectResult;
import org.playmore.common.transport.proto.GatewayDisconnectRequest;
import org.playmore.common.transport.proto.GatewayDisconnectResponse;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.gateway.net.ConnectionContext;
import org.playmore.gateway.net.VertxWebSocketServerCloseTest;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * {@link GateNetComponent#handleGatewayDisconnect} 断连控制单测（W2-3）。
 * <p>
 * 覆盖：按完整 ChannelId 查找（NOT_FOUND）、roleId 精确校验（STALE）、
 * 物理关闭（SUCCESS/CLOSE_FAILED）、重复断连幂等。
 */
public class GateNetComponentDisconnectTest {

    private GateNetComponent component;

    @Before
    public void setUp() {
        // 仅实例化（不启动网络、不注入 Guice 依赖）；handleGatewayDisconnect 只依赖连接映射
        component = new GateNetComponent(0);
    }

    @Test
    public void unknownChannelShouldRespondNotFound() {
        GatewayDisconnectResponse response = disconnect(100L, "ch-x", 1);

        assertEquals(DisconnectResult.DISCONNECT_RESULT_NOT_FOUND, response.getResult());
        assertEquals(7L, response.getRequestId());
    }

    @Test
    public void roleIdMismatchShouldRespondStaleAndKeepConnection() {
        AtomicInteger closeCount = new AtomicInteger();
        ConnectionContext conn = bindConnection("ch-1", 1, 100L, closeCount, false);

        GatewayDisconnectResponse response = disconnect(200L, "ch-1", 1);

        assertEquals(DisconnectResult.DISCONNECT_RESULT_STALE, response.getResult());
        // 禁止按 roleId 模糊关闭：连接保留且未触发 close
        assertSame(conn, component.getConnection(new ChannelId("ch-1", 1)));
        assertEquals(0, closeCount.get());
    }

    @Test
    public void unboundRoleConnectionShouldCloseByExactChannel() {
        AtomicInteger closeCount = new AtomicInteger();
        ConnectionContext conn = bindConnection("ch-1", 1, null, closeCount, false);
        assertNull(conn.getRoleId());

        // 未绑定 roleId 的连接（如 BeginGame 认证不一致被拒场景）允许按精确 channelId 关闭：
        // channelId 为网关 CONFIRM 阶段生成的 UUID，客户端不可伪造，且本接口仅内部 gRPC 可达
        GatewayDisconnectResponse response = disconnect(100L, "ch-1", 1);

        assertEquals(DisconnectResult.DISCONNECT_RESULT_SUCCESS, response.getResult());
        assertEquals(1, closeCount.get());
        assertNull(component.getConnection(new ChannelId("ch-1", 1)));
    }

    @Test
    public void exactMatchShouldCloseAndRespondSuccess() {
        AtomicInteger closeCount = new AtomicInteger();
        ConnectionContext conn = bindConnection("ch-1", 1, 100L, closeCount, false);
        component.maxConnect.set(1);

        GatewayDisconnectResponse response = disconnect(100L, "ch-1", 1);

        assertEquals(DisconnectResult.DISCONNECT_RESULT_SUCCESS, response.getResult());
        assertEquals(1, closeCount.get());
        // 关闭权已认领：映射立即移除；来源标记为 SERVER
        assertNull(component.getConnection(new ChannelId("ch-1", 1)));
        assertEquals(ConnectionContext.CloseInitiator.SERVER, conn.getCloseInitiator());
    }

    @Test
    public void duplicateDisconnectShouldCloseAtMostOnce() {
        AtomicInteger closeCount = new AtomicInteger();
        bindConnection("ch-1", 1, 100L, closeCount, false);

        GatewayDisconnectResponse first = disconnect(100L, "ch-1", 1);
        GatewayDisconnectResponse second = disconnect(100L, "ch-1", 1);

        assertEquals(DisconnectResult.DISCONNECT_RESULT_SUCCESS, first.getResult());
        // 重复请求：映射已被认领移除 → NOT_FOUND，不重复触发 close
        assertEquals(DisconnectResult.DISCONNECT_RESULT_NOT_FOUND, second.getResult());
        assertEquals(1, closeCount.get());
    }

    @Test
    public void closeFailureShouldRespondCloseFailedAndCleanup() {
        AtomicInteger closeCount = new AtomicInteger();
        ConnectionContext conn = bindConnection("ch-1", 1, 100L, closeCount, true);
        component.maxConnect.set(1);

        GatewayDisconnectResponse response = disconnect(100L, "ch-1", 1);

        assertEquals(DisconnectResult.DISCONNECT_RESULT_CLOSE_FAILED, response.getResult());
        assertEquals(1, closeCount.get());
        // close 失败兜底清理：连接标记关闭、计数回收、来源 SERVER
        assertTrue(conn.isClosed());
        assertEquals(0, component.maxConnect.get());
        assertEquals(ConnectionContext.CloseInitiator.SERVER, conn.getCloseInitiator());
    }

    @Test
    public void alreadyClosedConnectionShouldRespondNotFound() {
        ConnectionContext conn = bindConnection("ch-1", 1, 100L, new AtomicInteger(), false);
        conn.markClosed();

        GatewayDisconnectResponse response = disconnect(100L, "ch-1", 1);

        assertEquals(DisconnectResult.DISCONNECT_RESULT_NOT_FOUND, response.getResult());
    }

    @Test
    public void gatewayServerIdMismatchShouldRespondNotFound() {
        bindConnection("ch-1", 1, 100L, new AtomicInteger(), false);

        // 完整 ChannelId 查找：gatewayServerId 不同即视为不同连接
        GatewayDisconnectResponse response = disconnect(100L, "ch-1", 2);

        assertEquals(DisconnectResult.DISCONNECT_RESULT_NOT_FOUND, response.getResult());
        assertNotNull(component.getConnection(new ChannelId("ch-1", 1)));
    }

    // ======================== 测试辅助 ========================

    private ConnectionContext bindConnection(String channelId, int gatewayServerId, Long roleId,
                                             AtomicInteger closeCount, boolean failClose) {
        ConnectionContext conn = new ConnectionContext(
                VertxWebSocketServerCloseTest.fakeWebSocket(closeCount, failClose));
        ChannelId id = new ChannelId(channelId, gatewayServerId);
        conn.setChannelId(id);
        conn.setRoleId(roleId);
        component.addConnection(id, conn);
        return conn;
    }

    private GatewayDisconnectResponse disconnect(long roleId, String channelId, int gatewayServerId) {
        GatewayDisconnectRequest request = GatewayDisconnectRequest.newBuilder()
                .setRoleId(roleId)
                .setChannelId(PbChannelId.newBuilder()
                        .setChannelId(channelId)
                        .setGatewayServerId(gatewayServerId)
                        .build())
                .setReason(DisconnectReason.DISCONNECT_REASON_SLOW_PLAYER)
                .setReasonText("slow player kick")
                .setRequestId(7L)
                .build();

        AtomicReference<GatewayDisconnectResponse> responseRef = new AtomicReference<>();
        component.handleGatewayDisconnect(request, new StreamObserver<>() {
            @Override
            public void onNext(GatewayDisconnectResponse value) {
                responseRef.set(value);
            }

            @Override
            public void onError(Throwable t) {
                throw new AssertionError("unexpected onError", t);
            }

            @Override
            public void onCompleted() {
                // unary 语义由 onNext 承载
            }
        });
        GatewayDisconnectResponse response = responseRef.get();
        assertNotNull("ACK 必须回传", response);
        return response;
    }
}
