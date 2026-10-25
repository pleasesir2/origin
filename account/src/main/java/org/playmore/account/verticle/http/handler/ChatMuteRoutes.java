package org.playmore.account.verticle.http.handler;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.config.ChatMuteAdminConfig;
import org.playmore.account.service.ChatMuteAdminService;
import org.playmore.account.service.NonceReplayGuard;
import org.playmore.account.verticle.http.HttpTraceContext;
import org.playmore.account.verticle.http.RouteRegistrar;
import org.playmore.account.verticle.http.RouteUtils;
import org.playmore.api.config.AppContext;
import org.playmore.common.crypto.HmacAuth;
import org.playmore.common.net.IpAccessControl;

import java.util.List;

/**
 * 聊天禁言 GM HTTP 路由（chat-mute 三级缓存）。
 * <p>
 * 挂载路径：{@code /chat-mute}
 * <ul>
 *   <li>{@code POST /chat-mute/set}    — GM 禁言（Mongo 权威 + Redis 投影 + game 内存失效）</li>
 *   <li>{@code POST /chat-mute/remove} — GM 解除禁言</li>
 *   <li>{@code POST /chat-mute/query}  — 查询禁言状态（Mongo + Redis 对照）</li>
 * </ul>
 * <p>
 * <b>鉴权方式</b>：与 {@link ChatBlockRoutes} 同款中间件——配置自洽性检查（不安全一律 503）、
 * 功能开关（默认关闭）、来源 CIDR 白名单（仅采信 TCP 对端地址，不信任 X-Forwarded-For）、
 * HMAC-SHA256 签名 + ±5 分钟时间戳窗口 + nonce 一次性消费。
 * 使用<b>独立</b>的 {@code chat.mute-gm.secret} 与独立开关。
 *
 * @author playmore
 */
@Log4j2
public class ChatMuteRoutes implements RouteRegistrar {

    private static final String MOUNT_PATH = "/chat-mute";
    private static final String HEADER_SIGNATURE = "X-ChatMute-Signature";
    private static final String HEADER_TIMESTAMP = "X-ChatMute-Timestamp";

    private final ChatMuteAdminService muteService;

    /** mount 时注入，Mongo/Redis await 阻塞逻辑经 executeBlocking 离开 event-loop */
    private Vertx vertx;

    private final boolean enabled;
    private final String secret;
    private final List<String> allowedCidrs;
    private final String configError;

    public ChatMuteRoutes() {
        this.muteService = AppContext.getBean(ChatMuteAdminService.class);
        this.enabled = ChatMuteAdminConfig.enabled();
        this.secret = ChatMuteAdminConfig.secret();
        this.allowedCidrs = ChatMuteAdminConfig.allowedCidrs();
        this.configError = ChatMuteAdminConfig.validateConfig();
        if (configError != null) {
            log.error("⚠️ GM 禁言接口配置不安全，接口将拒绝全部请求: {}", configError);
        } else if (enabled) {
            log.warn("⚠️ GM 禁言接口已启用（允许网段={}）；生产环境请确认已限制在管理内网", allowedCidrs);
        }
        log.info("GM 禁言 HTTP 路由已挂载：{} enable {}", MOUNT_PATH, enabled);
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
        sub.post("/set").handler(HttpTraceContext.traced(this::handleSet));
        sub.post("/remove").handler(HttpTraceContext.traced(this::handleRemove));
        sub.post("/query").handler(HttpTraceContext.traced(this::handleQuery));
        mainRouter.route(MOUNT_PATH + "/*").subRouter(sub);
    }

    /**
     * 功能开关 + 来源网段 + HMAC-SHA256 鉴权中间件（校验顺序：配置自洽 → 开关 → CIDR → 验签）。
     */
    private void authFilter(RoutingContext ctx) {
        if (configError != null) {
            log.error("拒绝 GM 禁言请求（配置不安全）: {}", configError);
            RouteUtils.fail(ctx, 503, "GM 禁言接口配置不安全，接口已禁用");
            return;
        }
        if (!enabled) {
            RouteUtils.fail(ctx, 403, "GM 禁言功能已关闭");
            return;
        }
        String remoteIp = resolveRemoteIp(ctx);
        if (!IpAccessControl.isAllowed(remoteIp, allowedCidrs)) {
            log.warn("拒绝 GM 禁言请求（来源不在允许网段）: ip={}, allowed={}", remoteIp, allowedCidrs);
            RouteUtils.fail(ctx, 403, "来源地址不被允许");
            return;
        }
        String signature = ctx.request().getHeader(HEADER_SIGNATURE);
        String timestampHeader = ctx.request().getHeader(HEADER_TIMESTAMP);
        if (signature == null || signature.isBlank() || timestampHeader == null || timestampHeader.isBlank()) {
            log.warn("GM 禁言鉴权失败（缺少签名头）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "GM 禁言鉴权失败");
            return;
        }
        String nonce = ctx.request().getHeader(NonceReplayGuard.HEADER_NONCE);
        if (NonceReplayGuard.isInvalidFormat(nonce)) {
            log.warn("GM 禁言鉴权失败（缺少或非法 nonce）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "GM 禁言鉴权失败");
            return;
        }
        long timestamp;
        try {
            timestamp = Long.parseLong(timestampHeader);
        } catch (NumberFormatException e) {
            RouteUtils.fail(ctx, 401, "GM 禁言鉴权失败");
            return;
        }
        byte[] body = extractBodyBytes(ctx);
        if (!HmacAuth.verify(secret, ctx.request().method().name(), ctx.request().path(),
                timestamp, body, signature, nonce)) {
            log.warn("GM 禁言鉴权失败: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "GM 禁言鉴权失败");
            return;
        }
        if (NonceReplayGuard.notFirstUse(nonce)) {
            log.warn("GM 禁言鉴权失败（nonce 重复使用, 疑似重放）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "GM 禁言鉴权失败");
            return;
        }
        ctx.next();
    }

    /** GM 禁言。请求体：{@code {"roleId":100001,"durationSeconds":3600,"reason":"刷屏","operator":"admin"}} */
    private void handleSet(RoutingContext ctx) {
        try {
            JsonObject body = readBody(ctx);
            Long roleId = body.getLong("roleId");
            Long durationSeconds = body.getLong("durationSeconds");
            if (roleId == null || roleId <= 0 || durationSeconds == null || durationSeconds <= 0) {
                RouteUtils.fail(ctx, 400, "缺少 roleId / durationSeconds（均需 >0）");
                return;
            }
            String reason = body.getString("reason", "");
            String operator = body.getString("operator", "gm");
            vertx.executeBlocking(() -> muteService.mute(roleId, durationSeconds, reason, operator))
                    .onComplete(ar -> completeOr500(ctx, ar, "禁言"));
        } catch (Exception e) {
            log.error("处理 GM 禁言请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    /** GM 解除禁言。请求体：{@code {"roleId":100001,"operator":"admin"}} */
    private void handleRemove(RoutingContext ctx) {
        try {
            JsonObject body = readBody(ctx);
            Long roleId = body.getLong("roleId");
            if (roleId == null || roleId <= 0) {
                RouteUtils.fail(ctx, 400, "缺少 roleId（>0）");
                return;
            }
            String operator = body.getString("operator", "gm");
            vertx.executeBlocking(() -> muteService.unmute(roleId, operator))
                    .onComplete(ar -> completeOr500(ctx, ar, "解除禁言"));
        } catch (Exception e) {
            log.error("处理 GM 解除禁言请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    /** 查询禁言状态。请求体：{@code {"roleId":100001}} */
    private void handleQuery(RoutingContext ctx) {
        try {
            JsonObject body = readBody(ctx);
            Long roleId = body.getLong("roleId");
            if (roleId == null || roleId <= 0) {
                RouteUtils.fail(ctx, 400, "缺少 roleId（>0）");
                return;
            }
            vertx.executeBlocking(() -> muteService.query(roleId))
                    .onComplete(ar -> completeOr500(ctx, ar, "查询禁言"));
        } catch (Exception e) {
            log.error("处理 GM 禁言查询请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }
}
