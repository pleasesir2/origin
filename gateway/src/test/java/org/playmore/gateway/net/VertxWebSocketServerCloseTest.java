package org.playmore.gateway.net;

import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.ServerWebSocket;
import org.junit.Test;
import org.playmore.common.msg.ChannelId;

import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * {@link VertxWebSocketServerComponent} 关闭链路竞态与幂等单测。
 * <p>
 * ServerWebSocket 使用 JDK 动态代理伪造（只实现 close/textHandlerID 语义），
 * {@link VertxWebSocketServerComponent#handleDisconnect} 包私有可见，用于模拟“晚到的 close 回调”。
 */
public class VertxWebSocketServerCloseTest {

    /**
     * 竞态加固：旧连接 A 的 close 回调晚于同 key 新连接 B 注册，不得移除 B。
     */
    @Test
    public void oldCloseCallbackMustNotRemoveReconnectedConnection() {
        TestWebSocketServer server = new TestWebSocketServer();
        ChannelId channelId = new ChannelId("ch-1", 1);

        ConnectionContext connA = new ConnectionContext(fakeWebSocket(new AtomicInteger(), false));
        connA.setChannelId(channelId);
        connA.setRoleId(100L);
        server.addConnection(channelId, connA);

        // 断连控制原子认领关闭权（W2-3 流程），随后玩家重连注册新连接 B
        assertTrue(server.removeConnection(channelId, connA));
        ConnectionContext connB = new ConnectionContext(fakeWebSocket(new AtomicInteger(), false));
        connB.setChannelId(channelId);
        connB.setRoleId(100L);
        server.addConnection(channelId, connB);
        server.maxConnect.set(2);

        // A 的 close 回调晚到：不得删除 B，计数只减 A 自己
        server.handleDisconnect(connA);

        assertSame(connB, server.getConnection(channelId));
        assertFalse(connB.isClosed());
        assertEquals(1, server.maxConnect.get());
        assertEquals(1, server.disconnectNotifyCount.get());
    }

    /**
     * 重复 close 回调幂等：timer/映射/计数/onDisconnect 只执行一次。
     */
    @Test
    public void duplicateCloseCallbackShouldCleanupOnlyOnce() {
        TestWebSocketServer server = new TestWebSocketServer();
        ChannelId channelId = new ChannelId("ch-2", 1);

        ConnectionContext conn = new ConnectionContext(fakeWebSocket(new AtomicInteger(), false));
        conn.setChannelId(channelId);
        conn.setRoleId(200L);
        server.addConnection(channelId, conn);
        server.maxConnect.set(1);

        server.handleDisconnect(conn);
        server.handleDisconnect(conn);

        assertEquals(0, server.maxConnect.get());
        assertEquals(1, server.disconnectNotifyCount.get());
        assertTrue(conn.isClosed());
    }

    /**
     * 服务端主动关闭成功后，close 回调进入统一清理时来源保持 SERVER（首写获胜）。
     */
    @Test
    public void serverInitiatedCloseShouldKeepServerInitiatorAfterCallback() {
        TestWebSocketServer server = new TestWebSocketServer();
        ChannelId channelId = new ChannelId("ch-3", 1);

        ConnectionContext conn = new ConnectionContext(fakeWebSocket(new AtomicInteger(), false));
        conn.setChannelId(channelId);
        server.addConnection(channelId, conn);
        server.maxConnect.set(1);

        Future<Void> future = server.closeConnection(conn, "server kick: SLOW_PLAYER");
        assertTrue(future.succeeded());

        // close 回调（客户端标记补标不得覆盖 SERVER）
        server.handleDisconnect(conn);
        assertEquals(ConnectionContext.CloseInitiator.SERVER, conn.getCloseInitiator());
        assertEquals("server kick: SLOW_PLAYER", conn.getCloseReason());
        assertEquals(0, server.maxConnect.get());
    }

    /**
     * 客户端自发断开：未经 closeConnection 标记，close 回调补标 CLIENT。
     */
    @Test
    public void clientInitiatedCloseShouldBeMarkedAsClient() {
        TestWebSocketServer server = new TestWebSocketServer();
        ChannelId channelId = new ChannelId("ch-4", 1);

        ConnectionContext conn = new ConnectionContext(fakeWebSocket(new AtomicInteger(), false));
        conn.setChannelId(channelId);
        server.addConnection(channelId, conn);
        server.maxConnect.set(1);

        server.handleDisconnect(conn);

        assertEquals(ConnectionContext.CloseInitiator.CLIENT, conn.getCloseInitiator());
        assertEquals(0, server.maxConnect.get());
    }

    /**
     * close 抛异常：返回 failedFuture，且兜底执行统一清理（计数不泄漏）。
     */
    @Test
    public void closeFailureShouldReturnFailedFutureAndFallbackCleanup() {
        TestWebSocketServer server = new TestWebSocketServer();
        ChannelId channelId = new ChannelId("ch-5", 1);

        ConnectionContext conn = new ConnectionContext(fakeWebSocket(new AtomicInteger(), true));
        conn.setChannelId(channelId);
        server.addConnection(channelId, conn);
        server.maxConnect.set(1);

        Future<Void> future = server.closeConnection(conn, "server kick");
        assertTrue(future.failed());

        // closeHandler 不再触发，closeConnection 兜底清理
        assertTrue(conn.isClosed());
        assertEquals(0, server.maxConnect.get());
        assertEquals(ConnectionContext.CloseInitiator.SERVER, conn.getCloseInitiator());
        assertEquals(1, server.disconnectNotifyCount.get());
    }

    /**
     * 已关闭连接重复 closeConnection：幂等返回成功，不再触发 close。
     */
    @Test
    public void closeOnAlreadyClosedConnectionShouldBeIdempotentSuccess() {
        TestWebSocketServer server = new TestWebSocketServer();
        AtomicInteger closeCount = new AtomicInteger();
        ConnectionContext conn = new ConnectionContext(fakeWebSocket(closeCount, false));
        conn.setChannelId(new ChannelId("ch-6", 1));

        conn.markClosed();
        Future<Void> future = server.closeConnection(conn, "server kick");

        assertTrue(future.succeeded());
        assertEquals(0, closeCount.get());
    }

    // ======================== 测试辅助 ========================

    /**
     * 伪造 ServerWebSocket：仅 close（计数/可失败）与 textHandlerID 有实际语义。
     * <p>public：供 {@code org.playmore.gateway.component} 包下的断连控制测试复用。
     */
    public static ServerWebSocket fakeWebSocket(AtomicInteger closeCount, boolean failClose) {
        return (ServerWebSocket) Proxy.newProxyInstance(
                VertxWebSocketServerCloseTest.class.getClassLoader(),
                new Class<?>[]{ServerWebSocket.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "close" -> {
                            closeCount.incrementAndGet();
                            if (failClose) {
                                throw new IllegalStateException("mock close failure");
                            }
                            return Future.succeededFuture();
                        }
                        case "textHandlerID" -> {
                            return "fake-handler-id";
                        }
                        case "toString" -> {
                            return "FakeServerWebSocket";
                        }
                        case "hashCode" -> {
                            return System.identityHashCode(proxy);
                        }
                        case "equals" -> {
                            return proxy == args[0];
                        }
                        default -> {
                            Class<?> returnType = method.getReturnType();
                            if (returnType == boolean.class) {
                                return false;
                            }
                            if (returnType == int.class || returnType == short.class) {
                                return 0;
                            }
                            if (returnType == long.class) {
                                return 0L;
                            }
                            return null;
                        }
                    }
                });
    }

    /**
     * 可独立实例化的服务器桩：不启动网络，仅记录 onDisconnect 次数。
     */
    static class TestWebSocketServer extends VertxWebSocketServerComponent {

        final AtomicInteger disconnectNotifyCount = new AtomicInteger();

        TestWebSocketServer() {
            super(0);
        }

        @Override
        protected void handleBinaryMessage(ConnectionContext connCtx, Buffer buffer) {
            // 测试不处理消息
        }

        @Override
        protected void onDisconnect(ConnectionContext connCtx) {
            disconnectNotifyCount.incrementAndGet();
        }
    }
}
