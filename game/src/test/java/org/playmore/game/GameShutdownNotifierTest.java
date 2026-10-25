package org.playmore.game;

import com.google.inject.AbstractModule;
import com.google.inject.Guice;
import org.junit.Before;
import org.junit.Test;
import org.playmore.api.config.AppContext;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.proto.RouteScope;
import org.playmore.common.transport.proto.RpcGatewayServiceClient;
import org.playmore.common.transport.proto.ServerOfflineNotice;
import org.playmore.common.transport.proto.ServerType;

import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;

/**
 * {@link GameShutdownNotifier#notifyGameOffline()} 关服下线通知单测。
 * <p>
 * 覆盖：通知消息字段正确性（serverType=GAME、serverId 取配置、
 * ALL 广播路由到全部网关、reason 非空），以及容器异常不上抛（关服路径绝不阻塞）。
 */
public class GameShutdownNotifierTest {

    private final AtomicReference<ServerOfflineNotice> captured = new AtomicReference<>();

    @Before
    public void setUp() {
        AppConfig.init();
        captured.set(null);

        RpcGatewayServiceClient capturingClient = (RpcGatewayServiceClient) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[]{RpcGatewayServiceClient.class},
                (proxy, method, args) -> {
                    if ("notifyServerOffline".equals(method.getName())) {
                        captured.set((ServerOfflineNotice) args[0]);
                    }
                    return null;
                });

        AppContext.init(Guice.createInjector(new AbstractModule() {
            @Override
            protected void configure() {
                bind(RpcGatewayServiceClient.class).toInstance(capturingClient);
            }
        }));
    }

    @Test
    public void noticeShouldTargetAllGatewaysWithGameIdentity() {
        GameShutdownNotifier.notifyGameOffline();

        ServerOfflineNotice notice = captured.get();
        assertNotNull("必须发出下线通知", notice);
        assertEquals(ServerType.GAME, notice.getServerType());
        assertEquals(AppConfig.getInt("treasure.game.server.id", 1), notice.getServerId());
        assertFalse(notice.getReason().isBlank());
        // ALL 广播路由：目标为全部网关节点
        assertEquals(RouteScope.ROUTE_SCOPE_ALL, notice.getRouteMeta().getScope());
        assertEquals(ServerType.GATEWAY, notice.getRouteMeta().getServerType());
    }

    @Test
    public void containerFailureMustNotPropagate() {
        // 容器不可用（未初始化 Injector 的类型）时关服通知必须静默失败，绝不上抛
        AppContext.init(null);
        GameShutdownNotifier.notifyGameOffline();
        // 执行到此处即通过（无异常上抛）
    }
}
