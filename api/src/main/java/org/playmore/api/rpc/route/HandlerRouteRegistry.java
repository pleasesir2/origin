package org.playmore.api.rpc.route;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 命名路由注册表（name → {@link HandlerRoute}，doc/refactor/48 §6.3）。
 * <p>
 * 启动期注册，启动完成后只读（{@link ConcurrentHashMap} 保证并发可见性）。
 * 重复注册同名路由视为配置错误，fail-fast 抛异常 —— 与「组件清单写错类名
 * 必须崩溃而非静默跳过」同一原则。
 * <p>
 * 只在两条路径出现：部署方组件 start() 注册路由（{@code register}）、
 * {@code AbstractRpcDispatcherComponent.freeze()} 按名查找并 bind 出最终 target
 * （{@code lookup}）。运行期消息路径<b>不</b>出现字符串查路由 —— 路由是启动期绑定器，
 * 不是运行期策略（doc/48 §6.1）。
 *
 * @author playmore
 */
public final class HandlerRouteRegistry {

    private static final Logger log = LogManager.getLogger(HandlerRouteRegistry.class);

    private static final Map<String, HandlerRoute> ROUTES = new ConcurrentHashMap<>();

    private HandlerRouteRegistry() {
    }

    /**
     * 注册一条命名路由（启动期调用）。
     *
     * @param route 路由实现
     * @throws IllegalStateException 同名路由已注册
     */
    public static void register(HandlerRoute route) {
        HandlerRoute prev = ROUTES.putIfAbsent(route.name(), route);
        if (prev != null) {
            throw new IllegalStateException(
                    "重复注册路由: " + route.name() + ", 已有: " + prev.getClass().getName()
                            + ", 新: " + route.getClass().getName());
        }
        log.info("注册命名路由: {} → {} ({}类执行域)", route.name(),
                route.getClass().getSimpleName(), describe(route));
    }

    /**
     * 按名查找路由。
     *
     * @param name 路由名
     * @return 路由；未注册返回 null
     */
    public static HandlerRoute lookup(String name) {
        return ROUTES.get(name);
    }

    /**
     * 已注册路由数（监控/测试用）。
     */
    public static int size() {
        return ROUTES.size();
    }

    /**
     * 清空注册表（仅测试 teardown 用，防静态表污染下一用例，doc/48 §17.1.12）。
     */
    public static void clear() {
        ROUTES.clear();
    }

    private static String describe(HandlerRoute route) {
        if (route instanceof EventBusHandlerRoute eventBusRoute) {
            return "EventBus:" + eventBusRoute.address().name()
                    + (eventBusRoute.mustDeliver() ? ",mustDeliver" : "");
        }
        if (route instanceof VirtualHandlerRoute) {
            return "Virtual:有界虚拟线程执行域";
        }
        return "自定义";
    }
}
