package org.playmore.api.handler;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.Set;

/**
 * Handler 泛型解析工具（仅启动期执行，禁止放进热路径）。
 * <p>
 * 沿 {@code getGenericSuperclass()} 向上走到泛型视图基类
 * （{@code BaseGatewayHandler} / {@code BasePlayerHandler} / {@code BaseLoginHandler}），
 * 取第 0 个泛型实参作为 handler 声明的请求类型 {@code Rq}。
 * 泛型实参在 class 文件的 Signature 属性里，未被擦除。
 * <p>
 * <b>解析不出时不猜</b>：原始类型（raw type）、中间层引入新类型变量等形态返回 {@code null}，
 * 由调用方按「未绑定 + warn」处理，绝不静默绑一个可能错的类型。
 * <p>
 * 注意：泛型视图三基类在 game 模块，api 无法直接引用其 {@code Class}，
 * 这里按<b>简名</b>匹配——三基类是框架固定类，业务不应自定义同名 handler 基类。
 *
 * @author playmore
 */
public final class HandlerGenerics {

    /**
     * 泛型视图基类简名（第一个泛型参数是 Rq 的 handler 基类）。
     */
    private static final Set<String> RQ_FIRST_BASES = Set.of(
            "BaseGatewayHandler", "BasePlayerHandler", "BaseLoginHandler", "BaseTypedFutureHandler");

    private HandlerGenerics() {
    }

    /**
     * 解析 handler 声明的请求类型 {@code Rq}。
     *
     * @param handlerClass handler 具体类
     * @return {@code Rq} 的 {@code Class}；非泛型视图 handler（如 {@code BaseVoidHandler} 系）
     *         或泛型解析不出时返回 {@code null}
     */
    public static Class<?> resolveRqType(Class<?> handlerClass) {
        Class<?> current = handlerClass;
        while (current != null && current != BaseRpcHandler.class) {
            Type genericSuperclass = current.getGenericSuperclass();
            if (genericSuperclass instanceof ParameterizedType pt
                    && pt.getRawType() instanceof Class<?> raw
                    && RQ_FIRST_BASES.contains(raw.getSimpleName())) {
                Type arg0 = pt.getActualTypeArguments()[0];
                // TypeVariable / 通配符 / 嵌套参数化类型：不猜，按解析不出处理
                return arg0 instanceof Class<?> cls ? cls : null;
            }
            current = current.getSuperclass();
        }
        return null;
    }
}
