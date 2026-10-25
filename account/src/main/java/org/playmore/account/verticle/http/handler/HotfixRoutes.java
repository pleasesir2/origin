package org.playmore.account.verticle.http.handler;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.core.net.SocketAddress;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.config.HotfixRemoteConfig;
import org.playmore.account.service.HotfixService;
import org.playmore.account.service.NonceReplayGuard;
import org.playmore.account.verticle.http.HttpTraceContext;
import org.playmore.account.verticle.http.RouteRegistrar;
import org.playmore.account.verticle.http.RouteUtils;
import org.playmore.api.config.AppContext;
import org.playmore.common.crypto.HmacAuth;
import org.playmore.common.net.IpAccessControl;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Java 热更平台 HTTP 路由。
 * <p>
 * 挂载路径：{@code /hotfix}
 * <ul>
 *   <li>{@code POST /hotfix/push}   — 推送补丁（Compile → dry_run 预检 → Apply → 入库）；
 *       {@code scope=one + serverId} 灰度单节点，{@code scope=all} 全量</li>
 *   <li>{@code POST /hotfix/revert} — 一键撤销（retransform 类恢复原始字节码）</li>
 *   <li>{@code POST /hotfix/query}  — 查询该类型全部节点 build 指纹与已生效补丁</li>
 * </ul>
 * <p>
 * <b>鉴权方式</b>：与 {@code GroovyRoutes} 同款中间件——配置自洽性检查（不安全一律 503）、
 * 功能开关（默认关闭）、来源 CIDR 白名单（仅采信 TCP 对端地址，不信任 X-Forwarded-For）、
 * HMAC-SHA256 签名 + ±5 分钟时间戳窗口。使用<b>独立</b>的 {@code hotfix.remote.secret}
 * 与独立开关，不与 groovy 共用。
 *
 * @author playmore
 */
@Log4j2
public class HotfixRoutes implements RouteRegistrar {

    private static final String MOUNT_PATH = "/hotfix";
    private static final String HEADER_SIGNATURE = "X-Hotfix-Signature";
    private static final String HEADER_TIMESTAMP = "X-Hotfix-Timestamp";

    /** 单次提交源码大小上限（与引擎侧一致：单文件 256KB / 64 文件） */
    private static final int MAX_SOURCE_COUNT = 64;

    private final HotfixService hotfixService;

    /** mount 时注入，阻塞编排逻辑经 executeBlocking 离开 event-loop */
    private Vertx vertx;

    private final boolean enabled;
    private final String secret;
    private final List<String> allowedCidrs;
    private final String configError;

    public HotfixRoutes() {
        this.hotfixService = AppContext.getBean(HotfixService.class);
        this.enabled = HotfixRemoteConfig.remoteEnabled();
        this.secret = HotfixRemoteConfig.remoteSecret();
        this.allowedCidrs = HotfixRemoteConfig.allowedCidrs();
        this.configError = HotfixRemoteConfig.validateRemoteConfig();
        if (configError != null) {
            log.error("⚠️ 远程热更配置不安全，接口将拒绝全部请求: {}", configError);
        } else if (enabled) {
            log.warn("⚠️ Java 热更平台接口已启用（允许网段={}）；生产环境请确认已限制在管理内网", allowedCidrs);
        }
        log.info("Java 热更平台 HTTP 路由已挂载：{} enable {}", MOUNT_PATH, enabled);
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
        sub.post("/push").handler(HttpTraceContext.traced(this::handlePush));
        sub.post("/revert").handler(HttpTraceContext.traced(this::handleRevert));
        sub.post("/query").handler(HttpTraceContext.traced(this::handleQuery));
        sub.post("/confirm").handler(HttpTraceContext.traced(this::handleConfirm));
        sub.post("/list").handler(HttpTraceContext.traced(this::handleList));
        mainRouter.route(MOUNT_PATH + "/*").subRouter(sub);
    }

    /**
     * 功能开关 + 来源网段 + HMAC-SHA256 鉴权中间件（校验顺序：配置自洽 → 开关 → CIDR → 验签）。
     */
    private void authFilter(RoutingContext ctx) {
        if (configError != null) {
            log.error("拒绝热更请求（配置不安全）: {}", configError);
            RouteUtils.fail(ctx, 503, "远程热更配置不安全，接口已禁用");
            return;
        }
        if (!enabled) {
            RouteUtils.fail(ctx, 403, "Java 热更功能已关闭");
            return;
        }
        String remoteIp = resolveRemoteIp(ctx);
        if (!IpAccessControl.isAllowed(remoteIp, allowedCidrs)) {
            log.warn("拒绝热更请求（来源不在允许网段）: ip={}, allowed={}", remoteIp, allowedCidrs);
            RouteUtils.fail(ctx, 403, "来源地址不被允许");
            return;
        }
        String signature = ctx.request().getHeader(HEADER_SIGNATURE);
        String timestampHeader = ctx.request().getHeader(HEADER_TIMESTAMP);
        if (signature == null || signature.isBlank() || timestampHeader == null || timestampHeader.isBlank()) {
            log.warn("热更鉴权失败（缺少签名头）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "热更鉴权失败");
            return;
        }
        // nonce 强制携带（安全审计 issue 5）：nonce 被签名绑定 + 一次性消费，防窗口内重放
        String nonce = ctx.request().getHeader(NonceReplayGuard.HEADER_NONCE);
        if (NonceReplayGuard.isInvalidFormat(nonce)) {
            log.warn("热更鉴权失败（缺少或非法 nonce）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "热更鉴权失败");
            return;
        }
        long timestamp;
        try {
            timestamp = Long.parseLong(timestampHeader);
        } catch (NumberFormatException e) {
            RouteUtils.fail(ctx, 401, "热更鉴权失败");
            return;
        }
        byte[] body = extractBodyBytes(ctx);
        if (!HmacAuth.verify(secret, ctx.request().method().name(), ctx.request().path(),
                timestamp, body, signature, nonce)) {
            log.warn("热更鉴权失败: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "热更鉴权失败");
            return;
        }
        if (NonceReplayGuard.notFirstUse(nonce)) {
            log.warn("热更鉴权失败（nonce 重复使用, 疑似重放）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "热更鉴权失败");
            return;
        }
        ctx.next();
    }

    /**
     * 推送补丁。
     * <pre>
     * {
     *   "serverType": "game",          // game / gateway / chat / account
     *   "scope": "one",                // one=灰度单节点（需 serverId）/ all=全量
     *   "serverId": 1,                 // 可选，仅 scope=one 定向
     *   "patchId": "HF123",            // 可选，缺省自动生成
     *   "sources": { "org.playmore.game.xxx.Foo": "package org.playmore.game.xxx; ..." }
     * }
     * </pre>
     */
    private void handlePush(RoutingContext ctx) {
        try {
            JsonObject body = ctx.body() != null ? ctx.body().asJsonObject() : null;
            if (body == null) {
                RouteUtils.fail(ctx, 400, "缺少请求体");
                return;
            }
            String serverType = body.getString("serverType");
            if (serverType == null || serverType.isBlank()) {
                RouteUtils.fail(ctx, 400, "缺少 serverType");
                return;
            }
            String scope = body.getString("scope", "one");
            if (!"one".equals(scope) && !"all".equals(scope)) {
                RouteUtils.fail(ctx, 400, "非法 scope: " + scope + "（仅支持 one / all）");
                return;
            }
            Integer serverId = body.getInteger("serverId");
            if ("one".equals(scope) && serverId == null) {
                RouteUtils.fail(ctx, 400, "灰度（scope=one）必须指定 serverId");
                return;
            }
            JsonObject sourcesJson = body.getJsonObject("sources");
            if (sourcesJson == null || sourcesJson.isEmpty()) {
                RouteUtils.fail(ctx, 400, "缺少 sources（fqcn → 源码）");
                return;
            }
            if (sourcesJson.size() > MAX_SOURCE_COUNT) {
                RouteUtils.fail(ctx, 400, "单次提交文件数超过上限: " + MAX_SOURCE_COUNT);
                return;
            }
            Map<String, String> sources = new LinkedHashMap<>();
            for (String fqcn : sourcesJson.fieldNames()) {
                sources.put(fqcn, sourcesJson.getString(fqcn));
            }
            String patchId = body.getString("patchId");

            log.info("热更推送请求: serverType={}, scope={}, serverId={}, patchId={}, 类数={}",
                    serverType, scope, serverId, patchId, sources.size());
            // Compile/Apply 编排最长阻塞 60s+，必须离开 event-loop（否则 gRPC 回调无法派发，自死锁）
            vertx.executeBlocking(() -> hotfixService.push(serverType, scope, serverId, patchId, sources))
                    .onComplete(ar -> completeOr500(ctx, ar, "推送"));
        } catch (Exception e) {
            log.error("处理热更推送请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    /**
     * 撤销补丁。请求体：{@code {"serverType":"game","scope":"all","serverId":null,"patchId":"HF123"}}
     */
    private void handleRevert(RoutingContext ctx) {
        try {
            JsonObject body = ctx.body() != null ? ctx.body().asJsonObject() : null;
            if (body == null) {
                RouteUtils.fail(ctx, 400, "缺少请求体");
                return;
            }
            String serverType = body.getString("serverType");
            String patchId = body.getString("patchId");
            if (serverType == null || patchId == null || patchId.isBlank()) {
                RouteUtils.fail(ctx, 400, "缺少 serverType 或 patchId");
                return;
            }
            String scope = body.getString("scope", "all");
            Integer serverId = body.getInteger("serverId");

            log.info("热更撤销请求: serverType={}, scope={}, serverId={}, patchId={}",
                    serverType, scope, serverId, patchId);
            vertx.executeBlocking(() -> hotfixService.revert(serverType, scope, serverId, patchId))
                    .onComplete(ar -> completeOr500(ctx, ar, "撤销"));
        } catch (Exception e) {
            log.error("处理热更撤销请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    /**
     * 查询节点状态。请求体：{@code {"serverType":"game"}}
     */
    private void handleQuery(RoutingContext ctx) {
        try {
            JsonObject body = ctx.body() != null ? ctx.body().asJsonObject() : null;
            String serverType = body != null ? body.getString("serverType") : null;
            if (serverType == null || serverType.isBlank()) {
                RouteUtils.fail(ctx, 400, "缺少 serverType");
                return;
            }
            // fan-out 聚合最长阻塞 65s，必须离开 event-loop（否则 gRPC 回调无法派发，自死锁）
            vertx.executeBlocking(() -> hotfixService.queryNodes(serverType))
                    .onComplete(ar -> completeOr500(ctx, ar, "查询"));
        } catch (Exception e) {
            log.error("处理热更查询请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    /**
     * 人工确认 PENDING_CONFIRM 补丁。请求体：{@code {"patchId":"HF123"}}
     */
    private void handleConfirm(RoutingContext ctx) {
        try {
            JsonObject body = ctx.body() != null ? ctx.body().asJsonObject() : null;
            String patchId = body != null ? body.getString("patchId") : null;
            if (patchId == null || patchId.isBlank()) {
                RouteUtils.fail(ctx, 400, "缺少 patchId");
                return;
            }
            log.info("热更确认请求: patchId={}", patchId);
            vertx.executeBlocking(() -> hotfixService.confirm(patchId))
                    .onComplete(ar -> completeOr500(ctx, ar, "确认"));
        } catch (Exception e) {
            log.error("处理热更确认请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

    /**
     * 列出仓库补丁。请求体：{@code {"serverType":"game","status":"ACTIVE"}}（均可选）
     */
    private void handleList(RoutingContext ctx) {
        try {
            JsonObject body = ctx.body() != null ? ctx.body().asJsonObject() : new JsonObject();
            String serverType = body.getString("serverType");
            String status = body.getString("status");
            vertx.executeBlocking(() -> hotfixService.listPatches(serverType, status))
                    .onComplete(ar -> completeOr500(ctx, ar, "列表"));
        } catch (Exception e) {
            log.error("处理热更列表请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }

}
