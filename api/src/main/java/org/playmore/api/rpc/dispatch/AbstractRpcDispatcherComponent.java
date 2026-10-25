package org.playmore.api.rpc.dispatch;

import io.github.classgraph.ClassGraph;
import io.github.classgraph.ClassInfo;
import io.github.classgraph.ScanResult;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.handler.BaseRpcHandler;
import org.playmore.api.handler.HandlerGenerics;
import org.playmore.api.handler.abs.BaseVoidHandler;
import org.playmore.api.rpc.RpcCmdExecutor;
import org.playmore.api.rpc.route.HandlerRoute;
import org.playmore.api.rpc.route.HandlerRouteRegistry;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.protocol.ProtocolMessages;

import java.lang.reflect.Constructor;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * RPC 命令分发器组件基类 —— 任何需要处理 {@code @CmdHandler} 业务 cmd 的服务继承它即可。
 * <p>
 * 一个服务接入完整分发链（框架直通 + 业务 cmd）只需三件事：
 * <pre>{@code
 * @AutoBind
 * public class ChatRpcDispatcherComponent extends AbstractRpcDispatcherComponent {
 *     @Override public String name() { return "chat-rpc-dispatcher"; }
 *     @Override protected String[] scanPackages() { return new String[]{"org.playmore.chat"}; }
 *     @Override protected List<HandlerRoute> routes() { return List.of(ChatHandlerRoutes.chatPlayer()); }
 * }
 * }</pre>
 * 再把类名写进本服务的 {@code components.conf}，Sink 继承 {@link AbstractRpcCommandSink} 即可 ——
 * 不需要再抄一份路由器、不需要抄框架钩子的接线。
 * <p>
 * <b>冻结流程</b>（doc/refactor/48 §8，afterStart 执行）：
 * <pre>{@code
 * 扫描 @CmdHandler
 *   → 解析 constructor / parser / handler type
 *   → 构建 RpcHandlerBinding（校验泛型 Rq 与协议账本）
 *   → HandlerRouteRegistry.lookup(routeName)
 *   → route.bind(binding) → 得到最终 RpcDispatchTarget（EventBus / Virtual / ...）
 *   → 放入 CmdDispatchTable.Builder
 *   → 冻结 binding 表 + 注册 RpcCmdExecutor 解析器
 *   → 原子安装 RpcCmdRouter table
 * }</pre>
 * 运行期 {@code RpcCmdRouter} 只做「归一化 → 一次 int 查表 → 目标虚调用」，
 * 不再看到 {@link HandlerRoute}（route 是启动期绑定器，不是运行期策略）。
 * <p>
 * <b>fail-fast</b>：{@link #freeze()} 时校验每个 handler 的 {@code route} 已注册、
 * {@code route.bind} 返回非 null target、泛型 Rq 与账本一致，任一失败中断启动 ——
 * 路由名是字符串没有编译期校验，启动期崩溃优于运行期静默丢消息。
 *
 * @author zhangpeng
 */
public abstract class AbstractRpcDispatcherComponent implements ComponentLifecycle {

    private static final Logger log = LogManager.getLogger(AbstractRpcDispatcherComponent.class);

    /**
     * 注册暂存区（启动期可写）。冻结后的运行期查表走 {@link #bindings}。
     */
    private final Map<Integer, HandlerEntry> staging = new ConcurrentHashMap<>();

    /**
     * 目标线程侧的冻结 binding 表（零装箱查表，经 {@link RpcCmdExecutor} 解析器暴露）。
     */
    private volatile FrozenIntMap<RpcHandlerBinding> bindings = FrozenIntMap.empty();

    private volatile boolean frozen;

    // ==================== 子类扩展点 ====================

    /**
     * {@code @CmdHandler} 扫描包（本服务自己的业务包）。
     */
    protected abstract String[] scanPackages();

    /**
     * 本组件负责注册的命名路由。
     * <p>
     * 只放「组件启动即可用」的路由；需要 Verticle 部署成功才可用的路由（如 login）
     * 应由对应部署器在 {@code deployVerticle} 成功回调里注册，
     * 使「未部署」等价于「路由未注册」→ 被 {@link #freeze()} 的 fail-fast 拦住。
     */
    protected List<HandlerRoute> routes() {
        return List.of();
    }

    /**
     * 分发表构建钩子：服务私有的直通钩子在此追加（通用钩子请登记到 {@link RpcDispatchHooks}）。
     *
     * @param builder 已含框架钩子与本服务全部业务 cmd 的构建器
     */
    protected void customize(CmdDispatchTable.Builder builder) {
    }

    // ==================== 生命周期 ====================

    @Override
    public void start() {
        for (HandlerRoute route : routes()) {
            HandlerRouteRegistry.register(route);
        }
    }

    /**
     * 所有组件 start 完成后：扫描 {@code @CmdHandler} → 冻结分发表 → 安装到路由器。
     */
    @Override
    public void afterStart() {
        try {
            autoRegister(scanPackages());
        } catch (Exception e) {
            log.error("[afterStart] {} @CmdHandler 自动注册失败", name(), e);
            throw new IllegalStateException(name() + " autoRegister 失败", e);
        }
        freeze();
    }

    @Override
    public void stop() {
        staging.clear();
        bindings = FrozenIntMap.empty();
        frozen = false;
        // 恢复 framework-only 表 + 清理解析器：防同 JVM 重启（测试）引用旧组件（doc/48 §19.5）
        RpcCmdExecutor.clearResolver();
        RpcCmdRouter.install(CmdDispatchTable.frameworkOnly());
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }

    // ==================== 注册 ====================

    /**
     * 扫描注册所有标注了 {@code @CmdHandler} 的 Handler 类。
     *
     * @param packages 需要扫描的包路径（支持多个）
     */
    @SuppressWarnings("unchecked")
    public void autoRegister(String... packages) throws NoSuchMethodException {
        try (ScanResult scanResult = new ClassGraph()
                .acceptPackages(packages)
                .enableAnnotationInfo()
                .enableClassInfo()
                .scan()) {

            for (ClassInfo classInfo : scanResult.getClassesWithAnnotation(CmdHandler.class)) {
                Class<?> clazz = classInfo.loadClass();
                CmdHandler annotation = clazz.getAnnotation(CmdHandler.class);
                if (annotation == null) {
                    continue;
                }
                if (!BaseRpcHandler.class.isAssignableFrom(clazz)) {
                    log.warn("@CmdHandler 标注在非 BaseRpcHandler 子类上, 已跳过: {}", clazz.getName());
                    continue;
                }

                Class<? extends BaseRpcHandler> handlerClass = (Class<? extends BaseRpcHandler>) clazz;
                // 扫描时一次性缓存 Constructor，避免每次请求都触发反射查找
                Constructor<? extends BaseRpcHandler> ctor = handlerClass.getDeclaredConstructor();
                ctor.setAccessible(true);
                Supplier<BaseRpcHandler> factory = () -> {
                    try {
                        return ctor.newInstance();
                    } catch (Exception e) {
                        throw new IllegalStateException("创建 Handler 实例失败: " + handlerClass.getName(), e);
                    }
                };

                register(annotation.rqCmd(), factory, handlerClass,
                        annotation.rsCmd(), annotation.route(), clazz.getSimpleName());
                log.info("自动注册 Handler: {} (rqCmd={}, rsCmd={}, route={})",
                        clazz.getSimpleName(), annotation.rqCmd(), annotation.rsCmd(), annotation.route());
            }
        }
        log.info("{} @CmdHandler 自动扫描完成, 共注册 {} 个 Handler", name(), staging.size());
    }

    /**
     * 手动注册 Handler。
     *
     * @param rqCmd   请求命令 ID
     * @param factory handler 工厂（每次请求创建新实例）
     * @param rsCmd   响应命令 ID
     * @param route   命名路由
     */
    public void register(int rqCmd, Supplier<? extends BaseRpcHandler> factory, int rsCmd, String route) {
        register(rqCmd, factory, null, rsCmd, route, "manual#" + rqCmd);
    }

    /**
     * 手动注册 Handler（带名字，用于启动日志与冲突报错）。
     */
    public void register(int rqCmd, Supplier<? extends BaseRpcHandler> factory, int rsCmd, String route,
                         String handlerName) {
        register(rqCmd, factory, null, rsCmd, route, handlerName);
    }

    /**
     * 手动注册 Handler（带 handler 类型，供启动期校验免于额外构造实例）。
     */
    private void register(int rqCmd, Supplier<? extends BaseRpcHandler> factory,
                          Class<? extends BaseRpcHandler> handlerType, int rsCmd, String route,
                          String handlerName) {
        HandlerEntry prev = staging.put(rqCmd,
                new HandlerEntry(factory, handlerType, rsCmd, route, handlerName, resolveRqParser(rqCmd)));
        if (prev != null) {
            log.warn("重复注册 handler, rqCmd: {}, 已覆盖: {} → {}", rqCmd, prev.handlerName(), handlerName);
        }
        if (frozen) {
            // 启动完成后追加注册（如源码热更新装载新 handler）：整表重建再替换，保持运行期只读语义
            log.warn("启动完成后追加注册 handler: {} (rqCmd={})，重建分发表", handlerName, rqCmd);
            freeze();
        }
    }

    /**
     * 注册期解析请求 Parser：cmdId → {@code ProtocolMessages} 编译期映射（零反射）。
     * <p>
     * 不绑定的两种情况（handler 全程零解析成本）：
     * <ul>
     *   <li>cmdId 不在账本（框架私有 cmd，如 Groovy 直通）；</li>
     *   <li>账本绑定的是空 message（{@code ClientClosingNtf} / {@code GatewayOfflineNtf} 等无字段协议）。</li>
     * </ul>
     */
    private static Parser<? extends Message> resolveRqParser(int rqCmd) {
        Message defaultInstance = ProtocolMessages.defaultInstance(rqCmd);
        if (defaultInstance == null || defaultInstance.getDescriptorForType().getFields().isEmpty()) {
            return null;
        }
        return ProtocolMessages.parser(rqCmd);
    }

    /**
     * 冻结注册结果：构建 binding 表 + cmd 分发表，并安装到 {@link RpcCmdRouter}。
     * <p>
     * 命名路由在此一次性绑定为最终 {@link RpcDispatchTarget}（EventBus / Virtual / ...），
     * 运行期不再有字符串查表，Router 不做 target 类型分支。
     *
     * @throws IllegalStateException 路由未注册 / bind 返回 null / 泛型校验失败
     */
    protected final synchronized void freeze() {
        CmdDispatchTable.Builder builder = CmdDispatchTable.builder();
        Map<Integer, RpcHandlerBinding> frozenBindings = new LinkedHashMap<>();
        for (Map.Entry<Integer, HandlerEntry> e : staging.entrySet()) {
            int rqCmd = e.getKey();
            HandlerEntry entry = e.getValue();
            RpcHandlerBinding binding = freezeBinding(rqCmd, entry);
            HandlerRoute route = HandlerRouteRegistry.lookup(entry.route());
            if (route == null) {
                throw new IllegalStateException(String.format(
                        "@CmdHandler %s 引用了未注册的路由: %s（rqCmd=%d）。"
                                + "路由由部署方在启动期注册，未注册通常意味着对应执行域没有就绪",
                        entry.handlerName(), entry.route(), rqCmd));
            }
            RpcDispatchTarget target = route.bind(binding);
            if (target == null) {
                throw new IllegalStateException(String.format(
                        "路由 %s 对 handler %s（rqCmd=%d）bind 返回 null target",
                        entry.route(), entry.handlerName(), rqCmd));
            }
            builder.handler(binding.rqCmd(), binding.handlerName(), target);
            frozenBindings.put(rqCmd, binding);
            log.info("冻结 Handler: {} (rqCmd={}, rsCmd={}, route={}, target={}, callCapable={})",
                    binding.handlerName(), binding.rqCmd(), binding.rsCmd(),
                    entry.route(), target.getClass().getSimpleName(), binding.callCapable());
        }
        customize(builder);

        bindings = FrozenIntMap.of(frozenBindings);
        RpcCmdExecutor.registerResolver(bindings::get);
        RpcCmdRouter.install(builder.build());
        frozen = true;
    }

    /**
     * 构建冻结 binding：解析 handler 类型 + 泛型 Rq 一致性校验（fail-fast）。
     */
    private RpcHandlerBinding freezeBinding(int rqCmd, HandlerEntry entry) {
        Class<? extends BaseRpcHandler> handlerType = entry.handlerType();
        if (handlerType == null) {
            handlerType = entry.factory().get().getClass();
        }
        validateRqBinding(rqCmd, entry, handlerType);
        return new RpcHandlerBinding(rqCmd, entry.rsCmd(), entry.handlerName(),
                handlerType, entry.factory(), entry.rqParser());
    }

    /**
     * 泛型 Rq 与账本绑定类型的一致性校验（fail-fast）。
     * <p>
     * 比对双方：handler 源码声明的泛型实参（{@link HandlerGenerics#resolveRqType}，仅启动期反射一次）
     * vs 账本中 rqCmd 绑定的 Java 类（{@code ProtocolMessages.defaultInstance}，零反射）。
     * 不一致直接抛异常中断启动——这是 R1 静默数据错误（proto3 宽容解析不报错、字段全默认值）
     * 在运行期前的最后一道拦截。泛型解析不出（原始类型等）时不猜，只 warn。
     */
    private void validateRqBinding(int rqCmd, HandlerEntry entry, Class<? extends BaseRpcHandler> handlerType) {
        Class<?> declared = HandlerGenerics.resolveRqType(handlerType);
        if (declared == null) {
            // BaseVoidHandler 系本就无请求泛型，正常放行；
            // 其余「绑定了 Parser 但泛型解析不出」的形态不猜类型，warn 留痕
            if (entry.rqParser() != null && !BaseVoidHandler.class.isAssignableFrom(handlerType)) {
                log.warn("handler 泛型解析不出（原始类型或中间层引入新类型变量？），"
                        + "跳过启动期一致性校验: {} (rqCmd={})", entry.handlerName(), rqCmd);
            }
            return;
        }
        Message defaultInstance = ProtocolMessages.defaultInstance(rqCmd);
        if (defaultInstance == null) {
            throw new IllegalStateException(String.format(
                    "@CmdHandler %s 声明了泛型 Rq = %s，但 rqCmd=%d 不在协议账本（ProtocolMessages）里，"
                            + "无法校验泛型一致性（框架私有 cmd 请继承 BaseVoidHandler，不要声明请求泛型）",
                    entry.handlerName(), declared.getName(), rqCmd));
        }
        if (entry.rqParser() == null) {
            throw new IllegalStateException(String.format(
                    "@CmdHandler %s 声明了泛型 Rq = %s，但 rqCmd=%d 绑定的是空 message %s（无字段可解析）。"
                            + "空 message 协议请继承 BaseVoidHandler，不要声明请求泛型",
                    entry.handlerName(), declared.getName(), rqCmd, defaultInstance.getClass().getName()));
        }
        Class<?> bound = defaultInstance.getClass();
        if (!bound.equals(declared)) {
            throw new IllegalStateException(String.format(
                    "@CmdHandler %s 的泛型 Rq = %s，与 rqCmd=%d 在账本中绑定的请求类型 %s 不一致"
                            + "（@CmdHandler 注解与泛型只改了一个？这会命中 R1 静默数据错误，必须修正）",
                    entry.handlerName(), declared.getName(), rqCmd, bound.getName()));
        }
    }

    // ==================== 查询 ====================

    /**
     * 已注册的 handler 数量。
     */
    public int size() {
        return staging.size();
    }

    /**
     * 查冻结表中的 binding（仅同包测试用，运行期请勿调用）。
     */
    RpcHandlerBinding binding(int rqCmd) {
        return bindings.get(rqCmd);
    }

    /**
     * Handler 注册条目（工厂 + 元数据，冻结前暂存形态）。
     *
     * @param factory     handler 工厂（每次请求创建新实例）
     * @param handlerType handler 类型（null = 未提供，冻结时经 factory 解析）
     * @param rsCmd       响应命令 ID
     * @param route       命名路由名（决定目标执行域）
     * @param handlerName handler 类名（启动日志 / 冲突报错用）
     * @param rqParser    注册期按 rqCmd 绑定的请求 Parser（null = 不解析请求，零成本）
     */
    public record HandlerEntry(Supplier<? extends BaseRpcHandler> factory,
                               Class<? extends BaseRpcHandler> handlerType, int rsCmd, String route,
                               String handlerName, Parser<? extends Message> rqParser) {
    }
}
