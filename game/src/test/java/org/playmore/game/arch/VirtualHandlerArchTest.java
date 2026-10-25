package org.playmore.game.arch;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.api.annotation.CmdHandler;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.rpc.RpcCmdExecutor;
import org.playmore.api.rpc.dispatch.AbstractRpcCommandSink;

import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.Assert.assertTrue;

/**
 * 虚拟执行域（{@code VirtualHandlerRoute} / {@code VirtualCmdHandlerTarget}）的结构上锁
 * （doc/refactor/48 §9.4，P6）。放 game 模块：它的测试 classpath 同时能看到
 * core / transport / api / game 四层编译产物，且虚拟 handler 当前都注册在 game。
 * <ul>
 *   <li>绑定虚拟路由（route="ops"）的 handler 必须实现
 *       {@link ActorIndependentRpcHandler}（与启动期 fail-fast 双保险）；</li>
 *   <li>{@link ActorIndependentRpcHandler} 实现类不得依赖 PlayerActor、
 *       不得调用 {@code VertxUtil.actor()}（Actor 无关证明被打破时第一时间拦住）；</li>
 *   <li>{@code EventBusCmdHandlerTarget} 不得依赖 {@code RpcVirtualExecutionDomain}
 *       （两种执行域物理隔离，防止目标类型间长出隐藏耦合）；</li>
 *   <li>{@code VirtualCmdHandlerTarget} 不得依赖 EventBus {@code Address} / {@code VertxUtil}
 *       （虚拟路径不得偷跑 EventBus）；</li>
 *   <li>Sink 实现（{@link AbstractRpcCommandSink} 子类）不得直接依赖
 *       {@link RpcCmdExecutor}（通用 cast/call 只能走基类 → Router；
 *       强类型编排走 {@code VirtualRpcExecutor}）。</li>
 * </ul>
 *
 * @author playmore
 */
public class VirtualHandlerArchTest {

    /** game 模块编译产物 */
    private static JavaClasses gameClasses;

    /** 全部 org.playmore 编译产物（core + transport + api + game） */
    private static JavaClasses allPlaymoreClasses;

    @BeforeClass
    public static void importClasses() throws URISyntaxException {
        Path testClassesDir = Path.of(
                VirtualHandlerArchTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path mainClassesDir = testClassesDir.resolveSibling("classes");
        assertTrue("未找到编译产物目录: " + mainClassesDir, Files.isDirectory(mainClassesDir));

        ClassFileImporter importer = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS);
        gameClasses = importer.importPath(mainClassesDir);
        assertTrue("game 编译产物为空，架构规则会被空跑: " + mainClassesDir, gameClasses.size() > 0);

        allPlaymoreClasses = importer.importPackages("org.playmore");
        assertTrue("未扫到任何 org.playmore 类", allPlaymoreClasses.size() > 0);
    }

    /**
     * 绑定虚拟路由（route="ops"，即 {@code VirtualHandlerRoute}）的 handler
     * 必须实现 {@link ActorIndependentRpcHandler}。
     * <p>
     * 启动期 {@code VirtualHandlerRoute.bind} 已 fail-fast，本规则把同类错误提前到
     * 构建期（不用起服务就能发现）。注解值经运行时反射读取，避开 ArchUnit 注解 API 的版本差异。
     */
    @Test
    public void virtual_route_handlers_must_be_actor_independent() {
        StringBuilder violations = new StringBuilder();
        gameClasses.stream()
                .filter(clazz -> clazz.tryGetAnnotationOfType(CmdHandler.class).isPresent())
                .forEach(clazz -> {
                    try {
                        CmdHandler annotation =
                                Class.forName(clazz.getFullName()).getAnnotation(CmdHandler.class);
                        if ("ops".equals(annotation.route())
                                && !ActorIndependentRpcHandler.class.isAssignableFrom(Class.forName(clazz.getFullName()))) {
                            violations.append("\n  ").append(clazz.getName())
                                    .append(" 绑定虚拟路由 ops 但未实现 ActorIndependentRpcHandler");
                        }
                    } catch (ClassNotFoundException e) {
                        violations.append("\n  ").append(clazz.getName()).append(" 无法加载: ").append(e.getMessage());
                    }
                });
        assertTrue("route=\"ops\" 的 handler 必须显式声明 Actor 无关（doc/48 §6.6）："
                        + violations,
                violations.length() == 0);
    }

    /**
     * {@link ActorIndependentRpcHandler} 实现类不得依赖 {@code PlayerActor}
     * （读写 Actor 内存状态 = Actor 无关证明失效）。
     */
    @Test
    public void actor_independent_handlers_must_not_depend_on_player_actor() {
        noClasses()
                .that().implement(ActorIndependentRpcHandler.class)
                .should().dependOnClassesThat().haveSimpleName("PlayerActor")
                .because("ActorIndependentRpcHandler 的实现不得读写任何 Actor 的内存状态（doc/48 §6.6）；"
                        + "需要 Player 状态的 handler 必须走 EventBusHandlerRoute（player / player-transient）")
                .check(allPlaymoreClasses);
    }

    /**
     * {@link ActorIndependentRpcHandler} 实现类不得调用 {@code VertxUtil.actor()}
     * （从当前 Context 解析 Actor = 隐式 Actor 依赖，虚拟线程上解析结果还是 null）。
     */
    @Test
    public void actor_independent_handlers_must_not_call_vertx_util_actor() {
        noClasses()
                .that().implement(ActorIndependentRpcHandler.class)
                .should().callMethodWhere(new com.tngtech.archunit.base.DescribedPredicate<>("调用 VertxUtil.actor()") {
                    @Override
                    public boolean test(com.tngtech.archunit.core.domain.JavaMethodCall call) {
                        return "org.playmore.common.util.VertxUtil".equals(call.getTargetOwner().getFullName())
                                && "actor".equals(call.getTarget().getName());
                    }
                })
                .because("虚拟线程上 VertxUtil.actor() 解析不到 Actor（doc/48 §6.6）；"
                        + "隐式 Actor 依赖必须改为 EventBusHandlerRoute 或显式查询")
                .check(allPlaymoreClasses);
    }

    /**
     * {@code EventBusCmdHandlerTarget} 不得依赖 {@code RpcVirtualExecutionDomain}
     * （EventBus 与虚拟两种执行域物理隔离，doc/48 §9.4-6）。
     */
    @Test
    public void event_bus_target_must_not_depend_on_virtual_domain() {
        noClasses()
                .that().haveSimpleName("EventBusCmdHandlerTarget")
                .should().dependOnClassesThat().haveSimpleName("RpcVirtualExecutionDomain")
                .because("EventBus 分发目标不得触碰虚拟执行域（两种执行域物理隔离，doc/48 §9.4）")
                .check(allPlaymoreClasses);
    }

    /**
     * {@code VirtualCmdHandlerTarget} 不得依赖 EventBus {@code Address} / {@code VertxUtil}
     * （虚拟路径不得偷跑 EventBus，doc/48 §9.4-7）。
     */
    @Test
    public void virtual_target_must_not_depend_on_event_bus() {
        noClasses()
                .that().haveSimpleName("VirtualCmdHandlerTarget")
                .should().dependOnClassesThat().haveFullyQualifiedName("org.playmore.common.util.VertxUtil")
                .orShould().dependOnClassesThat().haveFullyQualifiedName("org.playmore.api.verticle.eventbus.event.Address")
                .because("虚拟分发目标不得依赖 EventBus Address / VertxUtil 投递（doc/48 §9.4）；"
                        + "需要 EventBus 语义的 cmd 必须走 EventBusHandlerRoute")
                .check(allPlaymoreClasses);
    }

    /**
     * Sink 实现（{@link AbstractRpcCommandSink} 子类）不得直接依赖 {@link RpcCmdExecutor}
     * （通用 cast/call 由基类 final 方法经 RpcCmdRouter 分发；强类型编排走
     * {@code VirtualRpcExecutor}，doc/48 §9.4-5）。
     */
    @Test
    public void sinks_must_not_call_rpc_cmd_executor_directly() {
        noClasses()
                .that().areAssignableTo(AbstractRpcCommandSink.class)
                .should().dependOnClassesThat().haveFullyQualifiedName("org.playmore.api.rpc.RpcCmdExecutor")
                .because("Sink 的通用 cast/call 由 AbstractRpcCommandSink 走 RpcCmdRouter 分发（doc/48 §11.1）；"
                        + "Sink 直接调 RpcCmdExecutor 会绕过路由 / 归一化 / 指标")
                .check(allPlaymoreClasses);
    }
}
