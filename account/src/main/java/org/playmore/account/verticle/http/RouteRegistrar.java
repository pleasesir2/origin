package org.playmore.account.verticle.http;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.SocketAddress;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;


/**
 * HTTP 路由注册接口。
 * <p>
 * 每个业务模块实现该接口，通过 {@link #mount(Router, Vertx)} 将自己的子路由挂载到主路由上。
 * <p>
 * 使用方式：
 * <pre>
 *     Router main = Router.router(vertx);
 *     List&lt;RouteRegistrar&gt; modules = List.of(new AccountRoutes(), new GroovyRoutes());
 *     modules.forEach(m -&gt; m.mount(main, vertx));
 * </pre>
 *
 * @author playmore
 */
public interface RouteRegistrar {

    /**
     * 挂载点前缀，如 "/account"、"/groovy"。
     *
     * @return URL 路径前缀（不以 / 结尾）
     */
    String mountPath();

    /**
     * 构建并挂载子路由到主路由。
     *
     * @param mainRouter 主路由
     * @param vertx      Vertx 实例（用于构建 subRouter）
     */
    void mount(Router mainRouter, Vertx vertx);

    /**
     * 挂载顺序，值越小越先挂载。默认 100。
     * <p>
     * <b>什么时候需要覆写？</b>
     * <ul>
     *   <li>子路由存在通配符路径（如 {@code /*}、{@code /:path}），先挂会截胡后续精确路由</li>
     *   <li>某个模块提供了全局中间件（如统一鉴权、CORS），需要最先挂载</li>
     *   <li>降级 / 兜底 handler，需要最后挂载</li>
     * </ul>
     * 相同 order 时按类的全限定名字典序作为稳定次序。
     *
     * @return 挂载顺序值
     */
    default int order() {
        return 100;
    }

    /** executeBlocking 统一落点：成功回 200 JSON，失败回 500 */
    default void completeOr500(RoutingContext ctx, io.vertx.core.AsyncResult<JsonObject> ar, String action) {
        if (ar.succeeded()) {
            RouteUtils.ok(ctx, ar.result());
        } else {
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + ar.cause().getMessage());
        }
    }

    default JsonObject readBody(RoutingContext ctx) {
        JsonObject body = ctx.body() != null ? ctx.body().asJsonObject() : null;
        return body != null ? body : new JsonObject();
    }

    default byte[] extractBodyBytes(RoutingContext ctx) {
        try {
            if (ctx.body() != null && ctx.body().buffer() != null) {
                return ctx.body().buffer().getBytes();
            }
        } catch (Exception e) {
        }
        return new byte[0];
    }

    /**
     * 解析请求来源 IP。<b>不信任</b> {@code X-Forwarded-For} 等可伪造头部，仅使用 TCP 层对端地址。
     */
    default String resolveRemoteIp(RoutingContext ctx) {
        try {
            SocketAddress addr = ctx.request().remoteAddress();
            return addr == null ? null : addr.hostAddress();
        } catch (Exception e) {
            return null;
        }
    }
}
