package org.playmore.account.verticle.http.handler;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.SocketAddress;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.config.ChatBlockAdminConfig;
import org.playmore.account.service.ChatBlockAdminService;
import org.playmore.account.service.NonceReplayGuard;
import org.playmore.account.verticle.http.HttpTraceContext;
import org.playmore.account.verticle.http.RouteRegistrar;
import org.playmore.account.verticle.http.RouteUtils;
import org.playmore.api.config.AppContext;
import org.playmore.common.crypto.HmacAuth;
import org.playmore.common.net.IpAccessControl;

import java.util.List;

/**
 * 私聊黑名单 GM HTTP 路由（docs/refactor/45 §9.1）。
 * <p>
 * 挂载路径：{@code /chat-block}
 * <ul>
 *   <li>{@code POST /chat-block/list}   — 查询玩家黑名单（含昵称快照）</li>
 *   <li>{@code POST /chat-block/add}    — GM 强制拉黑</li>
 *   <li>{@code POST /chat-block/remove} — GM 强制解除（被解除者下次私聊立即放行）</li>
 *   <li>{@code POST /chat-block/clear}  — 清空玩家黑名单</li>
 * </ul>
 * <p>
 * <b>鉴权方式</b>：与 {@code HotfixRoutes} 同款中间件——配置自洽性检查（不安全一律 503）、
 * 功能开关（默认关闭）、来源 CIDR 白名单（仅采信 TCP 对端地址，不信任 X-Forwarded-For）、
 * HMAC-SHA256 签名 + ±5 分钟时间戳窗口 + nonce 一次性消费。
 * 使用<b>独立</b>的 {@code chat.gm.secret} 与独立开关，不与 groovy/hotfix 共用。
 *
 * @author playmore
 */
@Log4j2
public class ChatBlockRoutes implements RouteRegistrar {

    private static final String MOUNT_PATH = "/chat-block";
    private static final String HEADER_SIGNATURE = "X-ChatBlock-Signature";
    private static final String HEADER_TIMESTAMP = "X-ChatBlock-Timestamp";

    private final ChatBlockAdminService blockService;

    /** mount 时注入，RPC await 阻塞逻辑经 executeBlocking 离开 event-loop */
    private Vertx vertx;

    private final boolean enabled;
    private final String secret;
    private final List<String> allowedCidrs;
    private final String configError;

    public ChatBlockRoutes() {
        this.blockService = AppContext.getBean(ChatBlockAdminService.class);
        this.enabled = ChatBlockAdminConfig.enabled();
        this.secret = ChatBlockAdminConfig.secret();
        this.allowedCidrs = ChatBlockAdminConfig.allowedCidrs();
        this.configError = ChatBlockAdminConfig.validateConfig();
        if (configError != null) {
            log.error("⚠️ GM 黑名单接口配置不安全，接口将拒绝全部请求: {}", configError);
        } else if (enabled) {
            log.warn("⚠️ GM 黑名单接口已启用（允许网段={}）；生产环境请确认已限制在管理内网", allowedCidrs);
        }
        log.info("GM 黑名单 HTTP 路由已挂载：{} enable {}", MOUNT_PATH, enabled);
    }

    @Override
    public String mountPath() {
        return MOUNT_PATH;
    }

    @Override
    public void mount(Router mainRouter, Vertx vertx) {
        this.vertx = vertx;
        Router sub = Router.router(vertx);
        sub.route().handler(HttpTraceContext.traced(this::authFilter));
        sub.post("/list").handler(HttpTraceContext.traced(this::handleList));
        sub.post("/add").handler(HttpTraceContext.traced(this::handleAdd));
        sub.post("/remove").handler(HttpTraceContext.traced(this::handleRemove));
        sub.post("/clear").handler(HttpTraceContext.traced(this::handleClear));
        mainRouter.route(MOUNT_PATH + "/*").subRouter(sub);
    }

    /**
     * 功能开关 + 来源网段 + HMAC-SHA256 鉴权中间件（校验顺序：配置自洽 → 开关 → CIDR → 验签）。
     */
    private void authFilter(RoutingContext ctx) {
        if (configError != null) {
            log.error("拒绝 GM 黑名单请求（配置不安全）: {}", configError);
            RouteUtils.fail(ctx, 503, "GM 黑名单接口配置不安全，接口已禁用");
            return;
        }
        if (!enabled) {
            RouteUtils.fail(ctx, 403, "GM 黑名单功能已关闭");
            return;
        }
        String remoteIp = resolveRemoteIp(ctx);
        if (!IpAccessControl.isAllowed(remoteIp, allowedCidrs)) {
            log.warn("拒绝 GM 黑名单请求（来源不在允许网段）: ip={}, allowed={}", remoteIp, allowedCidrs);
            RouteUtils.fail(ctx, 403, "来源地址不被允许");
            return;
        }
        String signature = ctx.request().getHeader(HEADER_SIGNATURE);
        String timestampHeader = ctx.request().getHeader(HEADER_TIMESTAMP);
        if (signature == null || signature.isBlank() || timestampHeader == null || timestampHeader.isBlank()) {
            log.warn("GM 黑名单鉴权失败（缺少签名头）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "GM 黑名单鉴权失败");
            return;
        }
        String nonce = ctx.request().getHeader(NonceReplayGuard.HEADER_NONCE);
        if (NonceReplayGuard.isInvalidFormat(nonce)) {
            log.warn("GM 黑名单鉴权失败（缺少或非法 nonce）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "GM 黑名单鉴权失败");
            return;
        }
        long timestamp;
        try {
            timestamp = Long.parseLong(timestampHeader);
        } catch (NumberFormatException e) {
            RouteUtils.fail(ctx, 401, "GM 黑名单鉴权失败");
            return;
        }
        byte[] body = extractBodyBytes(ctx);
        if (!HmacAuth.verify(secret, ctx.request().method().name(), ctx.request().path(),
                timestamp, body, signature, nonce)) {
            log.warn("GM 黑名单鉴权失败: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "GM 黑名单鉴权失败");
            return;
        }
        if (NonceReplayGuard.notFirstUse(nonce)) {
            log.warn("GM 黑名单鉴权失败（nonce 重复使用, 疑似重放）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "GM 黑名单鉴权失败");
            return;
        }
        ctx.next();
    }

    /** 查询黑名单。请求体：{@code {"roleId":100001,"limit":100}} */
    private void handleList(RoutingContext ctx) {
        try {
            JsonObject body = readBody(ctx);
            Long roleId = body.getLong("roleId");
            if (roleId == null || roleId <= 0) {
                RouteUtils.fail(ctx, 400, "缺少 roleId（>0）");
                return;
            }
            Integer limit = body.getInteger("limit", 100);
            vertx.executeBlocking(() -> blockService.list(roleId, limit))
                    .onComplete(ar -> completeOr500(ctx, ar, "查询"));
        } catch (Exception e) {
            log.error("处理 GM 黑名单查询请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    /** GM 拉黑。请求体：{@code {"roleId":100001,"targetRoleId":200002,"targetName":"x","operator":"admin"}} */
    private void handleAdd(RoutingContext ctx) {
        try {
            JsonObject body = readBody(ctx);
            Long roleId = body.getLong("roleId");
            Long targetRoleId = body.getLong("targetRoleId");
            if (roleId == null || roleId <= 0 || targetRoleId == null || targetRoleId <= 0) {
                RouteUtils.fail(ctx, 400, "缺少 roleId / targetRoleId（均需 >0）");
                return;
            }
            String targetName = body.getString("targetName", "");
            String operator = body.getString("operator", "gm");
            vertx.executeBlocking(() -> blockService.add(roleId, targetRoleId, targetName, operator))
                    .onComplete(ar -> completeOr500(ctx, ar, "拉黑"));
        } catch (Exception e) {
            log.error("处理 GM 拉黑请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    /** GM 强制解除。请求体：{@code {"roleId":100001,"targetRoleId":200002,"operator":"admin"}} */
    private void handleRemove(RoutingContext ctx) {
        try {
            JsonObject body = readBody(ctx);
            Long roleId = body.getLong("roleId");
            Long targetRoleId = body.getLong("targetRoleId");
            if (roleId == null || roleId <= 0 || targetRoleId == null || targetRoleId <= 0) {
                RouteUtils.fail(ctx, 400, "缺少 roleId / targetRoleId（均需 >0）");
                return;
            }
            String operator = body.getString("operator", "gm");
            vertx.executeBlocking(() -> blockService.remove(roleId, targetRoleId, operator))
                    .onComplete(ar -> completeOr500(ctx, ar, "解除"));
        } catch (Exception e) {
            log.error("处理 GM 解除拉黑请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    /** GM 清空。请求体：{@code {"roleId":100001,"operator":"admin"}} */
    private void handleClear(RoutingContext ctx) {
        try {
            JsonObject body = readBody(ctx);
            Long roleId = body.getLong("roleId");
            if (roleId == null || roleId <= 0) {
                RouteUtils.fail(ctx, 400, "缺少 roleId（>0）");
                return;
            }
            String operator = body.getString("operator", "gm");
            vertx.executeBlocking(() -> blockService.clear(roleId, operator))
                    .onComplete(ar -> completeOr500(ctx, ar, "清空"));
        } catch (Exception e) {
            log.error("处理 GM 清空黑名单请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

}
