package org.playmore.account.verticle;

import io.github.classgraph.ClassGraph;
import io.github.classgraph.ClassInfo;
import io.github.classgraph.ScanResult;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.handler.BodyHandler;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.verticle.http.RouteRegistrar;
import org.playmore.account.verticle.http.TracingRouteHandler;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.common.config.AppConfig;

import java.lang.reflect.Constructor;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * 账号服 HTTP 接入 Verticle（Vert.x Web）。
 * <p>
 * 本类只负责 HTTP Server 装配（BodyHandler + 端口监听），
 * 具体接口分组由 {@link RouteRegistrar} 各实现类通过 SubRouter 挂载。
 * <p>
 * 采用 <b>ClassGraph 包扫描 + 反射实例化</b> 自动发现路由模块，
 * 新增业务模块只需在 {@link #ROUTES_SCAN_PACKAGE} 包下新建 {@code XxxRoutes implements RouteRegistrar} 即可，
 * 无需回本类修改注册列表。
 *
 * @author playmore
 */
@Log4j2
public class AccountHttpActor extends BaseVerticle {

    /**
     * RouteRegistrar 实现类的扫描包路径
     */
    private static final String ROUTES_SCAN_PACKAGE = "org.playmore.account.verticle.http.handler";

    @Override
    public void start() throws Exception {
        super.start();

        int port = AppConfig.getInt("account.http.port", 8090);
        String host = AppConfig.getString("account.http.host", "0.0.0.0");

        Router mainRouter = Router.router(vertx);
        // 入口级追踪（最先挂载）：每个 HTTP 请求创建 SERVER Span 并同步 traceId 到 MDC，
        // 出站 gRPC 调用自动继承该链路（见 TracingRouteHandler 类注释）
        mainRouter.route().handler(new TracingRouteHandler());
        // CORS（紧跟追踪之后，先于 BodyHandler 处理 OPTIONS 预检）：
        // Creator / h5 之外的独立客户端（如 Cocos 预览页 localhost:7456）浏览器侧 fetch
        // 跨域访问账号服会被同源策略拦截，必须回显 Access-Control 响应头。
        // 手写极简 handler 而不用 Vert.x CorsHandler，规避 4.5.x addOrigin("*") 行为差异；
        // 开发期全放开，接入线上域名后按需收紧 origin 白名单。
        mainRouter.route().handler(ctx -> {
            ctx.response().putHeader("Access-Control-Allow-Origin", "*")
                    .putHeader("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
                    .putHeader("Access-Control-Allow-Headers", "Content-Type, Authorization")
                    .putHeader("Access-Control-Max-Age", "86400");
            if (ctx.request().method() == io.vertx.core.http.HttpMethod.OPTIONS) {
                ctx.response().setStatusCode(204).end();
            } else {
                ctx.next();
            }
        });
        mainRouter.route().handler(BodyHandler.create());

        // 自动扫描并挂载所有业务模块的子路由
        List<RouteRegistrar> modules = scanRoutes();
        for (RouteRegistrar module : modules) {
            module.mount(mainRouter, vertx);
            log.info("HTTP 路由模块挂载成功: {} -> {}",
                    module.getClass().getSimpleName(), module.mountPath());
        }

        PmFuture.await(vertx.createHttpServer(new HttpServerOptions().setTcpNoDelay(true))
                .requestHandler(mainRouter)
                .listen(port, host));
        log.info("账号服 HTTP 接入启动成功, host: {}, port: {}, modules: {}",
                host, port, modules.size());
    }

    /**
     * 扫描指定包下所有 {@link RouteRegistrar} 实现类，反射实例化。
     * <p>
     * 要求：
     * <ul>
     *   <li>是 {@link RouteRegistrar} 的具体实现类（非接口/抽象类）</li>
     *   <li>提供 public 无参构造函数</li>
     * </ul>
     * 挂载顺序：先按 {@link RouteRegistrar#order()} 升序，相同 order 时按类的全限定名字典序，
     * 避免不同环境挂载顺序漂移。
     *
     * @return 已实例化的路由模块列表（已排序）
     */
    private List<RouteRegistrar> scanRoutes() {
        List<RouteRegistrar> modules = new ArrayList<>();
        try (ScanResult scanResult = new ClassGraph()
                .acceptPackages(AccountHttpActor.ROUTES_SCAN_PACKAGE)
                .enableClassInfo()
                .scan()) {

            for (ClassInfo info : scanResult.getClassesImplementing(RouteRegistrar.class.getName())) {
                Class<?> clazz = info.loadClass();
                // 跳过接口和抽象类
                if (clazz.isInterface() || Modifier.isAbstract(clazz.getModifiers())) {
                    continue;
                }
                try {
                    Constructor<?> ctor = clazz.getDeclaredConstructor();
                    ctor.setAccessible(true);
                    RouteRegistrar instance = (RouteRegistrar) ctor.newInstance();
                    modules.add(instance);
                } catch (NoSuchMethodException e) {
                    log.error("RouteRegistrar 实现类缺少无参构造函数, 已跳过: {}", clazz.getName());
                } catch (Exception e) {
                    log.error("RouteRegistrar 实例化失败, 已跳过: {}", clazz.getName(), e);
                }
            }
        }
        // 先按 order 升序，再按类名字典序（相同 order 时稳定）
        modules.sort(Comparator
                .comparingInt(RouteRegistrar::order)
                .thenComparing(m -> m.getClass().getName()));
        log.info("RouteRegistrar 扫描完成, 包路径: {}, 发现 {} 个模块", AccountHttpActor.ROUTES_SCAN_PACKAGE, modules.size());
        return modules;
    }

    @Override
    protected String uniqueAddress() {
        return String.valueOf(this.hashCode());
    }
}