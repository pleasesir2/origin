package org.playmore.account.verticle.http.handler;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.service.GroovyScriptService;
import org.playmore.account.service.NonceReplayGuard;
import org.playmore.account.verticle.http.HttpTraceContext;
import org.playmore.account.verticle.http.RouteRegistrar;
import org.playmore.account.verticle.http.RouteUtils;
import org.playmore.api.config.AppContext;
import org.playmore.common.crypto.HmacAuth;
import org.playmore.common.groovy.GroovySandboxConfig;
import org.playmore.common.net.IpAccessControl;

import java.util.List;

/**
 * 远程 Groovy 脚本执行 HTTP 路由。
 * <p>
 * 挂载路径：{@code /groovy}
 * <ul>
 *   <li>{@code POST /groovy/execute} — 转发到目标 game 服执行 Groovy 脚本</li>
 * </ul>
 * <p>
 * 通过 SubRouter 级别的 handler 统一做「开关 + 鉴权」中间件，业务 handler 只关心业务逻辑。
 * <p>
 * <b>鉴权方式</b>：HMAC-SHA256 请求签名。客户端使用共享密钥对
 * {@code METHOD + "\n" + PATH + "\n" + TIMESTAMP + "\n" + SHA256(BODY)} 进行签名，
 * 通过 {@code X-Groovy-Signature} 与 {@code X-Groovy-Timestamp} 请求头传递；
 * 服务端复用同一密钥验签，并校验时间戳在 ±5 分钟窗口内，防止重放攻击。
 *
 * @author playmore
 */
@Log4j2
public class GroovyRoutes implements RouteRegistrar {

    private static final String MOUNT_PATH = "/groovy";
    private static final String HEADER_SIGNATURE = "X-Groovy-Signature";
    private static final String HEADER_TIMESTAMP = "X-Groovy-Timestamp";

    private final GroovyScriptService groovyScriptService;

    /**
     * groovy 远程执行开关
     */
    private final boolean enabled;
    /**
     * groovy 鉴权 secret
     */
    private final String secret;
    /**
     * 允许访问的来源网段（CIDR）
     */
    private final List<String> allowedCidrs;
    /**
     * 配置校验失败原因（非 null 时一律拒绝服务）
     */
    private final String configError;

    public GroovyRoutes() {
        this.groovyScriptService = AppContext.getBean(GroovyScriptService.class);
        this.enabled = GroovySandboxConfig.remoteEnabled();
        this.secret = GroovySandboxConfig.remoteSecret();
        this.allowedCidrs = GroovySandboxConfig.allowedCidrs();
        this.configError = GroovySandboxConfig.validateRemoteConfig();
        if (configError != null) {
            // 不抛异常阻断整个账号服启动，但该路由将始终拒绝服务并持续告警，
            // 使「配置不安全」立即可见且不可被忽略
            log.error("⚠️ 远程 Groovy 配置不安全，接口将拒绝全部请求: {}", configError);
        } else if (enabled) {
            log.warn("⚠️ 远程 Groovy 执行已启用（沙箱={}, 循环插桩={}, 超时={}ms, 允许网段={}）"
                            + "；生产环境请确认已限制在管理内网",
                    GroovySandboxConfig.sandboxEnabled(),
                    GroovySandboxConfig.loopCheckpointEnabled(),
                    GroovySandboxConfig.timeoutMillis(), allowedCidrs);
        }
        log.info("Groovy 脚本执行 HTTP 路由已挂载：{} enable {}", MOUNT_PATH, enabled);
    }

    @Override
    public String mountPath() {
        return MOUNT_PATH;
    }

    @Override
    public void mount(Router mainRouter, Vertx vertx) {
        Router sub = Router.router(vertx);
        // 子路由级中间件：功能开关 + 鉴权（对本模块所有接口统一生效）
        // traced 包装：虚拟线程模型下从 RoutingContext 恢复 traceId/spanId（见 HttpTraceContext）
        sub.route().handler(HttpTraceContext.traced(this::authFilter));
        sub.post("/execute").handler(HttpTraceContext.traced(this::handleExecute));
        mainRouter.route(MOUNT_PATH + "/*").subRouter(sub);
    }

    /**
     * 功能开关 + 来源网段 + HMAC-SHA256 鉴权中间件。
     * <p>
     * 校验顺序（任一失败即短路）：
     * <ol>
     *   <li>配置自洽性——空密钥/沙箱关闭等不安全配置直接拒绝</li>
     *   <li>功能开关——默认关闭</li>
     *   <li>来源 IP 必须落在允许的内网 CIDR 内（远程代码执行必须限制在管理网）</li>
     *   <li>HMAC-SHA256 签名 + 时间戳窗口校验，避免明文传输密钥与重放攻击</li>
     * </ol>
     */
    private void authFilter(RoutingContext ctx) {
        if (configError != null) {
            log.error("拒绝 Groovy 请求（配置不安全）: {}", configError);
            RouteUtils.fail(ctx, 503, "远程 Groovy 配置不安全，接口已禁用");
            return;
        }
        if (!enabled) {
            RouteUtils.fail(ctx, 403, "远程 Groovy 执行功能已关闭");
            return;
        }
        String remoteIp = resolveRemoteIp(ctx);
        if (!IpAccessControl.isAllowed(remoteIp, allowedCidrs)) {
            log.warn("拒绝 Groovy 请求（来源不在允许网段）: ip={}, allowed={}", remoteIp, allowedCidrs);
            RouteUtils.fail(ctx, 403, "来源地址不被允许");
            return;
        }
        String signature = ctx.request().getHeader(HEADER_SIGNATURE);
        String timestampHeader = ctx.request().getHeader(HEADER_TIMESTAMP);
        if (signature == null || signature.isBlank() || timestampHeader == null || timestampHeader.isBlank()) {
            log.warn("Groovy 鉴权失败（缺少签名头）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "Groovy 鉴权失败");
            return;
        }
        // nonce 强制携带（安全审计 issue 5）：nonce 被签名绑定 + 一次性消费，
        // 关闭「同一签名在 ±5 分钟窗口内原样重放」的通道
        String nonce = ctx.request().getHeader(NonceReplayGuard.HEADER_NONCE);
        if (NonceReplayGuard.isInvalidFormat(nonce)) {
            log.warn("Groovy 鉴权失败（缺少或非法 nonce）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "Groovy 鉴权失败");
            return;
        }
        long timestamp;
        try {
            timestamp = Long.parseLong(timestampHeader);
        } catch (NumberFormatException e) {
            log.warn("Groovy 鉴权失败（时间戳格式错误）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "Groovy 鉴权失败");
            return;
        }
        byte[] body = extractBodyBytes(ctx);
        String path = ctx.request().path();
        String method = ctx.request().method().name();
        if (!HmacAuth.verify(secret, method, path, timestamp, body, signature, nonce)) {
            log.warn("Groovy 鉴权失败: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "Groovy 鉴权失败");
            return;
        }
        if (NonceReplayGuard.notFirstUse(nonce)) {
            log.warn("Groovy 鉴权失败（nonce 重复使用, 疑似重放）: ip={}", remoteIp);
            RouteUtils.fail(ctx, 401, "Groovy 鉴权失败");
            return;
        }
        ctx.next();
    }

    /**
     * 处理远程 Groovy 脚本执行请求。
     * <p>
     * 请求体格式（本地文件模式）：
     * <pre>
     * {
     *   "serverType": "game",        // 可选，目标服务类型，默认 "game"（可为 "chat" 等）
     *   "scope": "one",              // 可选，"one"(默认)=单台 / "all"=该类型全部节点
     *   "serverId": 1000,            // 可选，仅 scope=one 时定向指定节点；缺省则类型内负载均衡
     *   "groovyPath": "Test",
     *   "methodName": "doGroovy",
     *   "inputs": "arg1 arg2"
     * }
     * </pre>
     * <p>
     * 请求体格式（远程源码模式）：
     * <pre>
     * {
     *   "serverType": "game",
     *   "scope": "all",              // 全部 game 节点各执行一次，逐台返回结果
     *   "scriptContent": "class Foo { String run(String[] args) { 'hello ' + args[0] } }",
     *   "methodName": "run",
     *   "inputs": "world"
     * }
     * </pre>
     */
    private void handleExecute(RoutingContext ctx) {
        try {
            log.info("Groovy 脚本执行 HTTP 请求: {}", ctx.request().path());
            JsonObject body = ctx.body() != null ? ctx.body().asJsonObject() : null;
            if (body == null) {
                RouteUtils.fail(ctx, 400, "缺少请求体");
                return;
            }

            String serverType = body.getString("serverType", "game");
            String scope = body.getString("scope", GroovyScriptService.SCOPE_ONE);
            Integer serverId = body.getInteger("serverId");
            String groovyPath = body.getString("groovyPath");
            String scriptContent = body.getString("scriptContent");
            String methodName = body.getString("methodName");
            String inputs = body.getString("inputs", "");

            if (!GroovyScriptService.SCOPE_ONE.equals(scope) && !GroovyScriptService.SCOPE_ALL.equals(scope)) {
                RouteUtils.fail(ctx, 400, "非法 scope: " + scope + "（仅支持 one / all）");
                return;
            }
            // groovyPath 和 scriptContent 至少提供一个
            boolean hasPath = groovyPath != null && !groovyPath.isBlank();
            boolean hasContent = scriptContent != null && !scriptContent.isBlank();
            if (!hasPath && !hasContent) {
                RouteUtils.fail(ctx, 400, "缺少 groovyPath 或 scriptContent（二选一）");
                return;
            }
            if (methodName == null || methodName.isBlank()) {
                RouteUtils.fail(ctx, 400, "缺少 methodName");
                return;
            }

            // 调用 GroovyScriptService 转发到目标服务执行（InvocationRoute：DIRECT / ANY / ALL）
            JsonObject resp = groovyScriptService.executeScript(
                    serverType, scope, serverId, groovyPath, scriptContent, methodName, inputs);
            RouteUtils.ok(ctx, resp);
        } catch (Exception e) {
            log.error("处理远程 Groovy 执行请求异常", e);
            RouteUtils.fail(ctx, 500, "服务器内部错误: " + e.getMessage());
        }
    }
}
