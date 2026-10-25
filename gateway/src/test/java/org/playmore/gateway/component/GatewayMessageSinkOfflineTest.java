package org.playmore.gateway.component;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.config.AppContext;
import org.playmore.api.disruptor.task.BaseTask;
import org.playmore.common.config.AppConfig;
import org.playmore.common.msg.ChannelId;
import org.playmore.common.transport.proto.RpcGameServiceClient;
import org.playmore.common.transport.proto.ServerOfflineNotice;
import org.playmore.common.transport.proto.ServerType;
import org.playmore.gateway.net.ConnectionContext;
import org.playmore.gateway.net.VertxWebSocketServerCloseTest;

import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link GatewayMessageSinkImpl#notifyServerOffline} 服务下线通知单测。
 * <p>
 * 覆盖：GAME 类型通知刷掉匹配 serverId 的全部连接（其他游戏服不受影响）、
 * 未知服务类型安全忽略（前向兼容）、入口异常不上抛。
 * <p>
 * 装配：最小 Guice Injector + 未启动网络的 {@link GateNetComponent} 桩
 * （反射注入 {@link GateServerComponent}，跳过 startNetServer）。
 */
public class GatewayMessageSinkOfflineTest {

    private GateServerComponent gateServerComponent;
    private GateNetComponent netComponent;
    private GatewayMessageSinkImpl sink;

    @Before
    public void setUp() throws Exception {
        AppConfig.init();

        gateServerComponent = new GateServerComponent();
        netComponent = new GateNetComponent(0);
        // 跳过 startNetServer（不起网络），直接注入未启动的网络组件桩
        Field field = GateServerComponent.class.getDeclaredField("gatewayNettyServer");
        field.setAccessible(true);
        field.set(gateServerComponent, netComponent);

        RpcGameServiceClient gameServiceStub = (RpcGameServiceClient) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[]{RpcGameServiceClient.class},
                (proxy, method, args) -> null);

        AppContext.init(Guice.createInjector(new AbstractModule() {
            @Override
            protected void configure() {
                bind(GateServerComponent.class).toInstance(gateServerComponent);
                bind(RpcGameServiceClient.class).toInstance(gameServiceStub);
                // 同步执行桩：生产经 noOrderDisruptor 异步消费，测试里直接 run() 保证断言可见
                bind(GateExecutorComponent.class).toInstance(new GateExecutorComponent() {
                    @Override
                    public boolean publishNoOrderReceiveTask(BaseTask task) {
                        task.run();
                        return true;
                    }
                });
            }
        }));

        // 构造即触发 initDependencies（依赖上面的最小 Injector）
        sink = new GatewayMessageSinkImpl(gateServerComponent);
    }

    @Test
    public void gameOfflineNoticeShouldKickMatchingConnections() {
        bindConnection("ch-1", 1, 100L);
        bindConnection("ch-2", 1, 101L);
        bindConnection("ch-3", 2, 200L);

        sink.notifyServerOffline(ServerOfflineNotice.newBuilder()
                .setServerType(ServerType.GAME)
                .setServerId(1)
                .setReason("graceful shutdown")
                .build());

        assertNull(netComponent.getConnection(new ChannelId("ch-1", 1)));
        assertNull(netComponent.getConnection(new ChannelId("ch-2", 1)));
        // 其他游戏服的连接不受影响
        assertNotNull(netComponent.getConnection(new ChannelId("ch-3", 1)));
    }

    @Test
    public void unknownServerTypeShouldBeIgnoredSafely() {
        bindConnection("ch-1", 1, 100L);

        // CHAT 类型暂无处理分支：安全忽略，不抛异常、不动连接
        sink.notifyServerOffline(ServerOfflineNotice.newBuilder()
                .setServerType(ServerType.CHAT)
                .setServerId(1)
                .setReason("chat shutdown")
                .build());

        assertNotNull(netComponent.getConnection(new ChannelId("ch-1", 1)));
    }

    @Test
    public void noticeWithoutMatchingConnectionShouldNotThrow() {
        AtomicInteger closeCount = new AtomicInteger();
        ConnectionContext conn = new ConnectionContext(
                VertxWebSocketServerCloseTest.fakeWebSocket(closeCount, false));
        ChannelId id = new ChannelId("ch-1", 1);
        conn.setChannelId(id);
        netComponent.addConnection(id, conn);

        sink.notifyServerOffline(ServerOfflineNotice.newBuilder()
                .setServerType(ServerType.GAME)
                .setServerId(999)
                .build());

        assertNotNull(netComponent.getConnection(id));
        assertEquals(0, closeCount.get());
        assertTrue(!conn.isClosed());
    }

    // ======================== 测试辅助 ========================

    private void bindConnection(String channelId, int gameServerId, long roleId) {
        ConnectionContext conn = new ConnectionContext(
                VertxWebSocketServerCloseTest.fakeWebSocket(new AtomicInteger(), false));
        ChannelId id = new ChannelId(channelId, 1);
        conn.setChannelId(id);
        conn.setRoleId(roleId);
        conn.setGameServerId(gameServerId);
        netComponent.addConnection(id, conn);
    }
}
