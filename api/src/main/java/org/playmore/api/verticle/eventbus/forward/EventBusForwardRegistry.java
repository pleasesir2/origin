package org.playmore.api.verticle.eventbus.forward;

import com.google.protobuf.Any;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import org.playmore.api.verticle.eventbus.event.Address;

import java.lang.reflect.Method;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * RPC → EventBus 直通转发白名单。
 * <p>
 * 远端可以构造任意 {@code event_address} + {@code Any} 载荷；若不做校验，等于把本进程
 * EventBus 对跨进程调用完全敞开。因此只允许事先登记过的「地址名 + 载荷类型」对通过。
 * <p>
 * <b>登记时机</b>：接收侧（通常是 game）在组件启动期调用 {@link #register(Address, Class)}。
 * 发送侧不需要登记——它只负责构造 {@code EventBusForwardRq}；若发了未登记的组合，
 * 接收侧拒绝并打指标。
 * <p>
 * <b>类型键</b>：取 protobuf 全名（如 {@code playmore.internal.EventBusForwardRq}），
 * 与 {@link Any#getTypeUrl()} 去掉 {@code type.googleapis.com/} 前缀后的部分一致。
 *
 * @author zhangpeng
 */
public final class EventBusForwardRegistry {

    private static final ConcurrentHashMap<String, Route> ROUTES = new ConcurrentHashMap<>();

    private EventBusForwardRegistry() {
    }

    /**
     * 一条白名单路由：目标 EventBus 地址 + 允许的载荷 Message 类型 + 预解析的 Parser。
     *
     * @param address      本地 EventBus 地址枚举
     * @param payloadClass 允许 unpack 的 protobuf Message 类型
     * @param parser       注册期预算好的载荷 Parser（运行期零反射，由白名单匹配保证类型正确）
     */
    public record Route(Address address, Class<? extends Message> payloadClass,
                        Parser<? extends Message> parser) {
    }

    /**
     * 登记一条允许的转发路径。
     * <p>
     * 重复登记同一（地址名, 类型）会覆盖；不同类型占同一地址名是允许的
     * （同一事件可接受多种载荷时分别登记）。
     *
     * @param address      目标地址
     * @param payloadClass 允许的载荷类型
     */
    public static void register(Address address, Class<? extends Message> payloadClass) {
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(payloadClass, "payloadClass");
        Message defaultInstance = defaultInstanceOf(payloadClass);
        String typeName = defaultInstance.getDescriptorForType().getFullName();
        ROUTES.put(key(address.name(), typeName),
                new Route(address, payloadClass, defaultInstance.getParserForType()));
    }

    /**
     * 按地址名 + Any.type_url 查找白名单。
     *
     * @param eventAddress {@code EventBusForwardRq.event_address}
     * @param payload      {@code EventBusForwardRq.payload}
     * @return 命中的路由；未登记返回 null
     */
    public static Route lookup(String eventAddress, Any payload) {
        if (eventAddress == null || eventAddress.isEmpty() || payload == null || payload.getTypeUrl().isEmpty()) {
            return null;
        }
        return ROUTES.get(key(eventAddress, typeNameOf(payload)));
    }

    /**
     * 当前已登记条数（测试 / 启动日志用）。
     */
    public static int size() {
        return ROUTES.size();
    }

    /**
     * 清空白名单（仅测试用）。
     */
    public static void clear() {
        ROUTES.clear();
    }

    private static String key(String eventAddress, String typeName) {
        return eventAddress.toUpperCase(Locale.ROOT) + '\0' + typeName;
    }

    /**
     * 从 Any.type_url 提取 protobuf 全名。
     * <p>{@code type.googleapis.com/playmore.foo.Bar} → {@code playmore.foo.Bar}</p>
     */
    public static String typeNameOf(Any any) {
        String url = any.getTypeUrl();
        int slash = url.lastIndexOf('/');
        return slash >= 0 ? url.substring(slash + 1) : url;
    }

    /**
     * 从 Message Class 取 protobuf 全名（与 {@link Any#pack} 写入的 type_url 后缀一致）。
     */
    public static String typeNameOf(Class<? extends Message> payloadClass) {
        return defaultInstanceOf(payloadClass).getDescriptorForType().getFullName();
    }

    /**
     * 取生成类的默认实例（注册期一次性反射；运行期解析走 {@link Route#parser()} 零反射）。
     */
    private static Message defaultInstanceOf(Class<? extends Message> payloadClass) {
        try {
            Method m = payloadClass.getMethod("getDefaultInstance");
            return (Message) m.invoke(null);
        } catch (ReflectiveOperationException e) {
            throw new IllegalArgumentException(
                    "无法解析 protobuf 全名，确认是 protoc 生成的 Message: " + payloadClass.getName(), e);
        }
    }
}
