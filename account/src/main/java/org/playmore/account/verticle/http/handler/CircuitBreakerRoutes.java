package org.playmore.account.verticle.http.handler;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.SocketAddress;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.service.CircuitSyncService;
import org.playmore.account.service.NonceReplayGuard;
import org.playmore.account.verticle.http.HttpTraceContext;
import org.playmore.account.verticle.http.RouteRegistrar;
import org.playmore.account.verticle.http.RouteUtils;
import org.playmore.api.circuit.CircuitBreaker;
import org.playmore.api.circuit.OverloadLevel;
import org.playmore.api.config.AppContext;
import org.playmore.common.crypto.HmacAuth;
import org.playmore.common.groovy.GroovySandboxConfig;
import org.playmore.common.net.IpAccessControl;

import java.util.List;

/**
 * 过载保护（熔断）GM 运维接口。
 * <p>
 * 挂载路径：{@code /gm/circuit}
 * <ul>
 *   <li>{@code GET  /gm/circuit/status} — 查询当前过载状态</li>
 *   <li>{@code POST /gm/circuit/trip}   — 手动置位（body: {@code {"level":"DEGRADED","reason":"活动压测"}}）</li>
 *   <li>{@code POST /gm/circuit/reset}  — 手动解除</li>
 * </ul>
 * <p>
 * <b>为什么需要手动开关</b>：真实运营中手工降级比自动触发用得更多——
 * 发现某活动导致压力异常时，可先关掉非核心功能（热点广播降频、拒绝新登录）保命，
 * 而不是被动等到崩溃。
 * <p>
 * <b>安全</b>：复用与远程 Groovy 相同的防护口径——
 * 内网 CIDR 白名单（只信 TCP 对端地址，不采信可伪造头部）+ HMAC-SHA256 请求签名。
 * 该接口能改变全服降级状态，防护级别必须与高危接口一致。
 * <p>
 * <b>跨进程同步</b>：{@code CircuitBreaker} 是进程内状态，而降级作用点全在 game 进程。
 * 本接口置位/解除成功后，除翻转本进程标志外，还通过 {@link CircuitSyncService}
 * 经 {@code RpcGameService.Broadcast}（scope=ALL）批量同步到全部 game 节点
 * （newest-wins 幂等应用），另有 {@code CircuitSyncComponent} 周期性全量对账兜底。
 * <p>
 * <b>多 account 节点限制</b>：状态权威源为接收 GM 调用的本节点进程内存，
 * account 集群部署时需对各节点分别调用（否则各 account 节点广播的状态不一致）。
 *
 * @author playmore
 */
@Log4j2
public class CircuitBreakerRoutes implements RouteRegistrar {

    private static final String MOUNT_PATH = "/gm/circuit";
    private static final String HEADER_SIGNATURE = "X-Gm-Signature";
    private static final String HEADER_TIMESTAMP = "X-Gm-Timestamp";

    /** 复用 groovy 远程执行的密钥与网段配置，避免再引入一套运维凭据。 */
    private final String secret;
    private final List<String> allowedCidrs;

    /** 跨进程同步：变更后批量广播到全部 game 节点。 */
    private final CircuitSyncService circuitSyncService;

    public CircuitBreakerRoutes() {
        this.secret = GroovySandboxConfig.remoteSecret();
        this.allowedCidrs = GroovySandboxConfig.allowedCidrs();
        this.circuitSyncService = AppContext.getBean(CircuitSyncService.class);
    }

    @Override
    public String mountPath() {
        return MOUNT_PATH;
    }

    @Override
    public void mount(Router mainRouter, Vertx vertx) {
        Router sub = Router.router(vertx);
        // traced 包装：虚拟线程模型下从 RoutingContext 恢复 traceId/spanId（见 HttpTraceContext）
        sub.route().handler(HttpTraceContext.traced(this::authFilter));
        sub.get("/status").handler(HttpTraceContext.traced(this::handleStatus));
        sub.post("/trip").handler(HttpTraceContext.traced(this::handleTrip));
        sub.post("/reset").handler(HttpTraceContext.traced(this::handleReset));
        mainRouter.route(MOUNT_PATH + "/*").subRouter(sub);
    }

    /**
     * 鉴权中间件：内网网段 + HMAC-SHA256 请求签名。
     * <p>
     * 与 Groovy 接口不同的是：查询状态也需要鉴权，
     * 因为过载状态本身属于运维敏感信息（可被用于判断攻击是否生效）。
     */
    private void authFilter(RoutingContext ctx) {
        String remoteIp = resolveRemoteIp(ctx);
        if (!IpAccessControl.isAllowed(remoteIp, allowedCidrs)) {
            log.warn("拒绝 GM 熔断请求（来源不在允许网段）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 403, "来源地址不被允许");
            return;
        }
        if (secret == null || secret.isBlank()) {
            log.error("拒绝 GM 熔断请求：未配置运维密钥（groovy.remote.secret）");
            RouteUtils.fail(ctx, 503, "未配置运维密钥，接口已禁用");
            return;
        }
        String signature = ctx.request().getHeader(HEADER_SIGNATURE);
        String timestampHeader = ctx.request().getHeader(HEADER_TIMESTAMP);
        if (signature == null || signature.isBlank() || timestampHeader == null || timestampHeader.isBlank()) {
            log.warn("GM 熔断接口鉴权失败（缺少签名头）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "鉴权失败");
            return;
        }
        // nonce 强制携带（安全审计 issue 5）：nonce 被签名绑定 + 一次性消费，防窗口内重放
        String nonce = ctx.request().getHeader(NonceReplayGuard.HEADER_NONCE);
        if (NonceReplayGuard.isInvalidFormat(nonce)) {
            log.warn("GM 熔断接口鉴权失败（缺少或非法 nonce）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "鉴权失败");
            return;
        }
        long timestamp;
        try {
            timestamp = Long.parseLong(timestampHeader);
        } catch (NumberFormatException e) {
            log.warn("GM 熔断接口鉴权失败（时间戳格式错误）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "鉴权失败");
            return;
        }
        byte[] body = extractBodyBytes(ctx);
        String path = ctx.request().path();
        String method = ctx.request().method().name();
        if (!HmacAuth.verify(secret, method, path, timestamp, body, signature, nonce)) {
            log.warn("GM 熔断接口鉴权失败: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "鉴权失败");
            return;
        }
        if (NonceReplayGuard.notFirstUse(nonce)) {
            log.warn("GM 熔断接口鉴权失败（nonce 重复使用, 疑似重放）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "鉴权失败");
            return;
        }
        ctx.next();
    }

    /**
     * 查询当前过载状态。
     */
    private void handleStatus(RoutingContext ctx) {
        RouteUtils.ok(ctx, statusJson());
    }

    /**
     * 手动置位过载等级。
     * <p>请求体：{@code {"level":"DEGRADED|CRITICAL","reason":"原因"}}
     */
    private void handleTrip(RoutingContext ctx) {
        try {
            JsonObject body = ctx.body() != null ? ctx.body().asJsonObject() : null;
            if (body == null) {
                RouteUtils.fail(ctx, 400, "缺少请求体");
                return;
            }
            String levelName = body.getString("level");
            if (levelName == null || levelName.isBlank()) {
                RouteUtils.fail(ctx, 400, "缺少 level（DEGRADED / CRITICAL / NORMAL）");
                return;
            }
            OverloadLevel target;
            try {
                target = OverloadLevel.valueOf(levelName.trim().toUpperCase());
            } catch (IllegalArgumentException e) {
                RouteUtils.fail(ctx, 400, "非法 level: " + levelName
                        + "（合法值: NORMAL / DEGRADED / CRITICAL）");
                return;
            }
            String reason = body.getString("reason", "GM 手动置位");
            boolean changed = CircuitBreaker.trip(target, reason, "gm");
            if (changed) {
                // 跨进程批量同步：降级作用点全在 game 进程，异步广播（fire-and-forget，周期对账兜底）
                circuitSyncService.broadcastCurrentState("gm-trip");
            }

            log.warn("GM 手动置位过载等级: target={}, reason={}, changed={}, ip={}",
                    target, reason, changed, resolveRemoteIp(ctx));
            RouteUtils.ok(ctx, statusJson().put("changed", changed));
        } catch (Exception e) {
            log.error("处理 GM 熔断置位请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    /**
     * 手动解除过载状态。
     */
    private void handleReset(RoutingContext ctx) {
        try {
            String reason = "GM 手动解除";
            JsonObject body = ctx.body() != null ? ctx.body().asJsonObject() : null;
            if (body != null) {
                reason = body.getString("reason", reason);
            }
            boolean changed = CircuitBreaker.reset(reason, "gm");
            if (changed) {
                circuitSyncService.broadcastCurrentState("gm-reset");
            }
            log.warn("GM 手动解除过载状态: reason={}, changed={}, ip={}",
                    reason, changed, resolveRemoteIp(ctx));
            RouteUtils.ok(ctx, statusJson().put("changed", changed));
        } catch (Exception e) {
            log.error("处理 GM 熔断解除请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    private static JsonObject statusJson() {
        return new JsonObject()
                .put("level", CircuitBreaker.level().name())
                .put("degraded", CircuitBreaker.isDegraded())
                .put("critical", CircuitBreaker.isCritical())
                .put("reason", CircuitBreaker.reason())
                .put("lastTripMillis", CircuitBreaker.lastTripMillis())
                .put("tripCount", CircuitBreaker.tripCount())
                .put("enabled", CircuitBreaker.enabled());
    }

}
