package org.playmore.account.verticle.http;

import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.RoutingContext;

/**
 * HTTP 响应工具类，统一 JSON 响应格式。
 *
 * @author playmore
 */
public final class RouteUtils {

    private static final String CONTENT_TYPE_JSON = "application/json; charset=utf-8";

    private RouteUtils() {
    }

    /**
     * 返回成功响应（code=0）。
     *
     * @param ctx  路由上下文
     * @param data 响应数据（会自动补充 code=0 字段）
     */
    public static void ok(RoutingContext ctx, JsonObject data) {
        JsonObject resp = data == null ? new JsonObject() : data.copy();
        if (!resp.containsKey("code")) {
            resp.put("code", 0);
        }
        ctx.response()
                .putHeader("Content-Type", CONTENT_TYPE_JSON)
                .end(resp.encode());
    }

    /**
     * 返回失败响应。
     *
     * @param ctx  路由上下文
     * @param code 业务错误码（&gt;=500 会设置 HTTP 状态码为 500，其余保持 200）
     * @param msg  错误信息
     */
    public static void fail(RoutingContext ctx, int code, String msg) {
        JsonObject resp = new JsonObject().put("code", code).put("message", msg);
        ctx.response()
                .setStatusCode(code >= 500 ? 500 : 200)
                .putHeader("Content-Type", CONTENT_TYPE_JSON)
                .end(resp.encode());
    }
}
