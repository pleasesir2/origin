package org.playmore.account.verticle.http.handler;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.service.AccountService;
import org.playmore.account.service.ServerListService;
import org.playmore.account.service.channel.ChannelAuthRegistry;
import org.playmore.account.service.channel.ChannelAuthenticator;
import org.playmore.account.verticle.http.HttpTraceContext;
import org.playmore.account.verticle.http.RouteRegistrar;
import org.playmore.account.verticle.http.RouteUtils;
import org.playmore.api.config.AppContext;

/**
 * 账号模块 HTTP 路由。
 * <p>
 * 挂载路径：{@code /account}
 * <ul>
 *   <li>{@code POST /account/auth}    — 注册 / 登录</li>
 *   <li>{@code GET  /account/servers} — 服务器列表（登录后拉取选服）</li>
 *   <li>{@code GET  /account/health}  — 健康检查</li>
 * </ul>
 *
 * @author playmore
 */
@Log4j2
public class AccountRoutes implements RouteRegistrar {

    private static final String MOUNT_PATH = "/account";

    private final AccountService accountService;
    private final ServerListService serverListService;

    public AccountRoutes() {
        this.accountService = AppContext.getBean(AccountService.class);
        this.serverListService = AppContext.getBean(ServerListService.class);
    }

    @Override
    public String mountPath() {
        return MOUNT_PATH;
    }

    @Override
    public void mount(Router mainRouter, Vertx vertx) {
        Router sub = Router.router(vertx);
        // traced 包装：虚拟线程模型下从 RoutingContext 恢复 traceId/spanId（见 HttpTraceContext）
        sub.post("/auth").handler(HttpTraceContext.traced(this::handleAuth));
        sub.get("/servers").handler(HttpTraceContext.traced(this::handleServers));
        sub.get("/health").handler(ctx ->
                ctx.response().putHeader("Content-Type", "text/plain").end("ok"));
        mainRouter.route(MOUNT_PATH + "/*").subRouter(sub);
    }

    /**
     * 处理注册 / 登录请求。
     */
    private void handleAuth(RoutingContext ctx) {
        try {
            JsonObject body = ctx.body() != null ? ctx.body().asJsonObject() : null;
            if (body == null) {
                RouteUtils.fail(ctx, 400, "缺少请求体");
                return;
            }
            String openId = body.getString("openId");
            if (openId == null || openId.isBlank()) {
                RouteUtils.fail(ctx, 400, "缺少 openId");
                return;
            }
            String channel = body.getString("channel", "");

            // 渠道鉴权：openId 合法性由渠道保证（第三方渠道校验 / 内网渠道密码），
            // 未注册的渠道一律拒绝，防止任意来源伪造 openId 登录他人账号
            ChannelAuthenticator authenticator = ChannelAuthRegistry.find(channel);
            if (authenticator == null) {
                log.warn("拒绝登录：未注册的渠道, channel: {}, openId: {}", channel, openId);
                RouteUtils.fail(ctx, 401, "渠道未接入");
                return;
            }
            try {
                authenticator.validate(openId, body);
            } catch (ChannelAuthenticator.ChannelAuthException e) {
                log.warn("渠道鉴权失败, channel: {}, openId: {}, reason: {}", channel, openId, e.getMessage());
                RouteUtils.fail(ctx, 401, e.getMessage());
                return;
            }

            AccountService.AuthResult result;
            try {
                // 认证流程内含渠道凭据查库校验（如内网渠道密码比对），失败抛 ChannelAuthException
                result = accountService.authenticate(openId, channel, authenticator, body);
            } catch (ChannelAuthenticator.ChannelAuthException e) {
                log.warn("渠道凭据校验失败, channel: {}, openId: {}, reason: {}", channel, openId, e.getMessage());
                RouteUtils.fail(ctx, 401, e.getMessage());
                return;
            }

            JsonObject resp = new JsonObject()
                    .put("code", 0)
                    .put("accountId", result.accountId())
                    .put("token", result.token())
                    .put("privateKey", result.privateKey())
                    .put("newAccount", result.newAccount());
            RouteUtils.ok(ctx, resp);
        } catch (Exception e) {
            log.error("处理账号认证请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误");
        }
    }

    /**
     * 处理服务器列表请求（客户端登录后拉取，用于选服）。
     * <p>响应：{@code {code:0, servers:[{serverId, name, host, port, zoneId, status, isNew, recommend}]}}</p>
     */
    private void handleServers(RoutingContext ctx) {
        try {
            JsonArray servers = new JsonArray();
            for (JsonObject doc : serverListService.listServers()) {
                servers.add(new JsonObject()
                        .put("serverId", doc.getInteger("_id"))
                        .put("name", doc.getString("name", ""))
                        .put("host", doc.getString("host", "127.0.0.1"))
                        .put("port", doc.getInteger("port", 8080))
                        .put("zoneId", doc.getInteger("zoneId", doc.getInteger("_id")))
                        .put("status", doc.getInteger("status", 1))
                        .put("isNew", doc.getBoolean("isNew", false))
                        .put("recommend", doc.getBoolean("recommend", false)));
            }
            RouteUtils.ok(ctx, new JsonObject().put("code", 0).put("servers", servers));
        } catch (Exception e) {
            log.error("处理服务器列表请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误");
        }
    }
}
