package org.playmore.api.verticle.eventbus.interceptor;

import io.vertx.core.Future;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryContext;
import io.vertx.core.eventbus.Message;
import org.junit.Test;
import org.playmore.api.actor.ActorActivatorRegistry;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.impl.EventBusEntry;

import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link ActorActivationInterceptor} 单元测试（D6）：
 * <ul>
 *   <li>无必达标记 → 快速放行</li>
 *   <li>域命中 → 调用激活器 ensureActive(targetId, hints) 后放行</li>
 *   <li>域未注册 → 退化为普通投递直接放行</li>
 *   <li>激活失败（目标不存在）→ 仍然放行（send 丢弃 / request 拿 NO_HANDLERS）</li>
 * </ul>
 */
public class ActorActivationInterceptorTest {

    private static final String TEST_ADDRESS = "eventbusentry_player_internal_event_10001";

    /**
     * 构造带指定 headers 的 DeliveryContext 假对象（动态代理，避免引入 mock 框架）。
     */
    @SuppressWarnings("unchecked")
    private static DeliveryContext<Object> fakeContext(MultiMap headers, AtomicBoolean nextCalled) {
        Message<Object> message = (Message<Object>) Proxy.newProxyInstance(
                ActorActivationInterceptorTest.class.getClassLoader(),
                new Class<?>[]{Message.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "headers" -> headers;
                    case "address" -> TEST_ADDRESS;
                    case "body" -> new Object();
                    default -> null;
                });
        return (DeliveryContext<Object>) Proxy.newProxyInstance(
                ActorActivationInterceptorTest.class.getClassLoader(),
                new Class<?>[]{DeliveryContext.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "message" -> message;
                    case "next" -> {
                        nextCalled.set(true);
                        yield null;
                    }
                    default -> null;
                });
    }

    private static MultiMap mustDeliverHeaders(String domain, String target) {
        MultiMap headers = MultiMap.caseInsensitiveMultiMap();
        headers.set(VertxUtil.HEADER_MUST_DELIVER, VertxUtil.MUST_DELIVER_ON);
        if (domain != null) {
            headers.set(VertxUtil.HEADER_ACTIVATION_DOMAIN, domain);
        }
        if (target != null) {
            headers.set(VertxUtil.HEADER_ACTIVATION_TARGET, target);
        }
        return headers;
    }

    @Test
    public void shouldPassThroughWhenNoMustDeliverHeader() {
        AtomicBoolean nextCalled = new AtomicBoolean(false);
        ActorActivationInterceptor.intercept(
                fakeContext(MultiMap.caseInsensitiveMultiMap(), nextCalled));
        assertTrue("无必达标记应立即放行", nextCalled.get());
    }

    @Test
    public void shouldInvokeActivatorForRegisteredDomain() {
        AtomicReference<String> capturedTarget = new AtomicReference<>();
        AtomicReference<MultiMap> capturedHints = new AtomicReference<>();
        ActorActivatorRegistry.register(EventBusEntry.PLAYER_INTERNAL_EVENT,
                (targetId, hints) -> {
                    capturedTarget.set(targetId);
                    capturedHints.set(hints);
                    return Future.succeededFuture(Boolean.TRUE);
                });
        try {
            AtomicBoolean nextCalled = new AtomicBoolean(false);
            MultiMap headers = mustDeliverHeaders(
                    EventBusEntry.PLAYER_INTERNAL_EVENT.name(), "10001");
            ActorActivationInterceptor.intercept(fakeContext(headers, nextCalled));

            assertEquals("激活器应收到消息头声明的 targetId", "10001", capturedTarget.get());
            assertTrue("激活成功应放行", nextCalled.get());
        } finally {
            ActorActivatorRegistry.unregister(EventBusEntry.PLAYER_INTERNAL_EVENT);
        }
    }

    @Test
    public void shouldDegradeToPlainDeliveryForUnregisteredDomain() {
        AtomicBoolean nextCalled = new AtomicBoolean(false);
        MultiMap headers = mustDeliverHeaders("SOME_UNREGISTERED_DOMAIN", "10001");
        ActorActivationInterceptor.intercept(fakeContext(headers, nextCalled));
        assertTrue("未注册域应退化为普通投递", nextCalled.get());
    }

    @Test
    public void shouldStillNextWhenActivationFails() {
        ActorActivatorRegistry.register(EventBusEntry.PLAYER_INTERNAL_EVENT,
                (targetId, hints) -> Future.succeededFuture(Boolean.FALSE));
        try {
            AtomicBoolean nextCalled = new AtomicBoolean(false);
            MultiMap headers = mustDeliverHeaders(
                    EventBusEntry.PLAYER_INTERNAL_EVENT.name(), "99999");
            ActorActivationInterceptor.intercept(fakeContext(headers, nextCalled));
            assertTrue("激活失败（存档缺失）仍应放行，由 EventBus NO_HANDLERS 表达失败",
                    nextCalled.get());
        } finally {
            ActorActivatorRegistry.unregister(EventBusEntry.PLAYER_INTERNAL_EVENT);
        }
    }

    @Test
    public void shouldPassThroughWhenMissingDomainOrTarget() {
        AtomicBoolean nextCalled = new AtomicBoolean(false);
        // 有必达标记但缺激活域/目标头 → 告警后按普通投递放行
        MultiMap headers = mustDeliverHeaders(null, null);
        ActorActivationInterceptor.intercept(fakeContext(headers, nextCalled));
        assertTrue(nextCalled.get());
    }
}
