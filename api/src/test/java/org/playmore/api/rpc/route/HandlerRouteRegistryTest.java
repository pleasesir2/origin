package org.playmore.api.rpc.route;

import org.junit.After;
import org.junit.Test;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

/**
 * {@link HandlerRouteRegistry} 单元测试：注册 / 查找 / 重复注册 fail-fast /
 * teardown 清理（doc/refactor/48 §17.1.12：静态表不得污染下一用例）。
 */
public class HandlerRouteRegistryTest {

    @After
    public void tearDown() {
        HandlerRouteRegistry.clear();
    }

    @Test
    public void shouldRegisterAndLookup() {
        EventBusHandlerRoute route = new EventBusHandlerRoute("test-registry-basic",
                PlayerEvent.EXC_PLAYER_EVENT, rq -> "10001", true);

        HandlerRouteRegistry.register(route);

        HandlerRoute found = HandlerRouteRegistry.lookup("test-registry-basic");
        assertSame(route, found);
        assertEquals("test-registry-basic", found.name());
        assertSame(PlayerEvent.EXC_PLAYER_EVENT, ((EventBusHandlerRoute) found).address());
        assertEquals("10001", ((EventBusHandlerRoute) found).targetId(null));
        assertEquals(true, ((EventBusHandlerRoute) found).mustDeliver());
    }

    @Test
    public void shouldReturnNullForUnknownRoute() {
        assertNull(HandlerRouteRegistry.lookup("test-registry-not-exists"));
    }

    @Test
    public void shouldFailFastOnDuplicateRegistration() {
        HandlerRoute route = new EventBusHandlerRoute("test-registry-dup",
                PlayerEvent.EXC_PLAYER_EVENT, rq -> null, false);
        HandlerRouteRegistry.register(route);

        // 同名重复注册 = 配置错误，必须 fail-fast（静默覆盖是比崩溃更坏的失败模式）
        assertThrows(IllegalStateException.class, () -> HandlerRouteRegistry.register(route));
    }

    @Test
    public void clearShouldRemoveAllRoutes() {
        HandlerRouteRegistry.register(new EventBusHandlerRoute("test-registry-clear",
                PlayerEvent.EXC_PLAYER_EVENT, rq -> null, false));
        HandlerRouteRegistry.clear();

        assertNull("teardown clear 后应查不到", HandlerRouteRegistry.lookup("test-registry-clear"));
        assertEquals(0, HandlerRouteRegistry.size());
    }
}
