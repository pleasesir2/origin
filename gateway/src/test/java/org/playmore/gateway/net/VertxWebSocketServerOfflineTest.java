package org.playmore.gateway.net;

import io.vertx.core.buffer.Buffer;
import org.junit.Test;
import org.playmore.common.msg.ChannelId;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.playmore.gateway.net.VertxWebSocketServerCloseTest.fakeWebSocket;

/**
 * {@link VertxWebSocketServerComponent#disConnectServer(Integer, String)} 服务下线刷连接单测
 * （NotifyServerOffline 链路网关侧核心语义）。
 * <p>
 * 覆盖：只刷匹配 serverId 的连接（其他游戏服/未选服连接不受影响）、
 * 返回刷掉数量、下线标记、重复通知幂等。
 * <p>
 * 注：断言用伪 ws 的 close 计数而非 {@code conn.isClosed()}——生产上 close 成功后
 * 由 closeHandler 异步回调触发 {@code handleDisconnect} 才 markClosed，本测试不模拟该回调。
 */
public class VertxWebSocketServerOfflineTest {

    @Test
    public void shouldKickOnlyMatchingGameServerConnections() {
        TestServer server = new TestServer();
        Bound game1ConnA = bind(server, "ch-1", 1, 100L);
        Bound game1ConnB = bind(server, "ch-2", 1, 101L);
        Bound game2Conn = bind(server, "ch-3", 2, 200L);
        Bound unconfirmedConn = bind(server, "ch-4", null, null);

        int kicked = server.disConnectServer(1, "游戏服下线: graceful shutdown");

        assertEquals(2, kicked);
        // 模拟 Vert.x closeHandler 异步回调：close 成功路径的统一清理（markClosed）由回调触发
        server.handleDisconnect(game1ConnA.conn());
        server.handleDisconnect(game1ConnB.conn());
        // 目标游戏服连接：移除 + 关闭 + 下线标记
        assertNull(server.getConnection(new ChannelId("ch-1", 1)));
        assertNull(server.getConnection(new ChannelId("ch-2", 1)));
        assertEquals(1, game1ConnA.closeCount().get());
        assertEquals(1, game1ConnB.closeCount().get());
        assertTrue(game1ConnA.conn().isGameServerSyncOffline());
        // 其他游戏服与未选服连接不受影响
        assertNotNull(server.getConnection(new ChannelId("ch-3", 1)));
        assertNotNull(server.getConnection(new ChannelId("ch-4", 1)));
        assertEquals(0, game2Conn.closeCount().get());
        assertEquals(0, unconfirmedConn.closeCount().get());
    }

    @Test
    public void duplicateNoticeShouldBeIdempotent() {
        TestServer server = new TestServer();
        bind(server, "ch-1", 1, 100L);

        int first = server.disConnectServer(1, "游戏服下线");
        int second = server.disConnectServer(1, "游戏服下线");

        assertEquals(1, first);
        assertEquals(0, second);
    }

    @Test
    public void noMatchingConnectionShouldKickNothing() {
        TestServer server = new TestServer();
        bind(server, "ch-1", 1, 100L);

        int kicked = server.disConnectServer(999, "游戏服下线");

        assertEquals(0, kicked);
        assertNotNull(server.getConnection(new ChannelId("ch-1", 1)));
    }

    // ======================== 测试辅助 ========================

    private Bound bind(TestServer server, String channelId, Integer gameServerId, Long roleId) {
        AtomicInteger closeCount = new AtomicInteger();
        ConnectionContext conn = new ConnectionContext(fakeWebSocket(closeCount, false));
        ChannelId id = new ChannelId(channelId, 1);
        conn.setChannelId(id);
        conn.setRoleId(roleId);
        conn.setGameServerId(gameServerId);
        server.addConnection(id, conn);
        return new Bound(conn, closeCount);
    }

    /** 连接 + 其伪 WebSocket 的 close 计数器 */
    record Bound(ConnectionContext conn, AtomicInteger closeCount) {
    }

    /**
     * 可独立实例化的服务器桩：不启动网络，仅承载连接映射。
     */
    static class TestServer extends VertxWebSocketServerComponent {

        TestServer() {
            super(0);
        }

        @Override
        protected void handleBinaryMessage(ConnectionContext connCtx, Buffer buffer) {
            // 测试不处理消息
        }

        @Override
        protected void onDisconnect(ConnectionContext connCtx) {
            // 测试不关心下线回调次数
        }
    }
}
