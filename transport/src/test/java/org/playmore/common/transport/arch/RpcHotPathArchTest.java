package org.playmore.common.transport.arch;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.common.transport.grpc.proxy.RpcCallRuntime;
import org.playmore.common.transport.grpc.proxy.RpcMethodHandle;
import org.playmore.common.transport.grpc.router.ServiceRouter;

import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.Assert.assertTrue;

/**
 * RPC 热路径机器上锁（doc/refactor/55 §14）：A1 热路径禁止逐项治理 getter；
 * A2 生成代理必须依赖 RpcMethodHandle；A3 拦截执行路径禁止依赖 ArrayList。
 *
 * @author playmore
 */
public class RpcHotPathArchTest {

    private static JavaClasses transportClasses;

    @BeforeClass
    public static void importTransportClasses() throws URISyntaxException {
        Path testClassesDir = Path.of(
                RpcHotPathArchTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path mainClassesDir = testClassesDir.resolveSibling("classes");
        assertTrue("未找到编译产物目录: " + mainClassesDir, Files.isDirectory(mainClassesDir));
        transportClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPath(mainClassesDir);
        assertTrue("transport 编译产物为空，架构规则会被空跑: " + mainClassesDir,
                transportClasses.size() > 0);
    }

    @Test
    public void hotPath_must_not_call_perItemGovernanceGetters() {
        ArchRule rule = noClasses()
                .that().haveFullyQualifiedName(RpcCallRuntime.class.getName())
                .or().haveNameMatching("org\\.playmore\\.common\\.transport\\.proto\\.Rpc\\w+ClientProxy")
                .should().callMethod(ServiceRouter.class, "getClusterStrategy", String.class, String.class)
                .orShould().callMethod(ServiceRouter.class, "getClusterStrategy", String.class)
                .orShould().callMethod(ServiceRouter.class, "getTimeout", String.class, String.class)
                .orShould().callMethod(ServiceRouter.class, "getTimeout", String.class)
                .orShould().callMethod(ServiceRouter.class, "getRetries", String.class, String.class)
                .orShould().callMethod(ServiceRouter.class, "getRetries", String.class)
                .orShould().callMethod(ServiceRouter.class, "isIdempotent", String.class, String.class)
                .orShould().callMethod(ServiceRouter.class, "getFailbackRetryInterval", String.class)
                .orShould().callMethod(ServiceRouter.class, "getFailbackMaxRetries", String.class)
                .because("热路径治理参数必须经 RpcMethodHandle 快照获取（doc/refactor/55 §14 A1），"
                        + "逐项 getter 每项重走 interfaceConfigs/methods 查找，6 项 = 6 轮重复解析");
        rule.check(transportClasses);
    }

    @Test
    public void clientProxies_must_depend_on_methodHandles() {
        ArchRule rule = classes()
                .that().resideInAPackage("org.playmore.common.transport.proto..")
                .and().haveSimpleNameEndingWith("ClientProxy")
                .should().dependOnClassesThat().areAssignableTo(RpcMethodHandle.class)
                .because("生成代理的每方法 RpcMethodHandle 是治理快照缓存槽"
                        + "（doc/refactor/55 §14 A2），改回字符串 + 逐项查找即回退旧热路径");
        rule.check(transportClasses);
    }

    @Test
    public void interceptorExecutionPath_must_not_depend_on_arrayList() {
        ArchRule rule = noClasses()
                .that().haveFullyQualifiedName("org.playmore.common.transport.grpc.interceptor.InterceptorPlan")
                .or().haveNameMatching("org\\.playmore\\.common\\.transport\\.grpc\\.interceptor\\.RpcInvocation(\\$.*)?")
                .should().dependOnClassesThat().haveFullyQualifiedName("java.util.ArrayList")
                .orShould().dependOnClassesThat().haveFullyQualifiedName("java.util.LinkedList")
                .because("拦截执行路径按 NOOP/Single/Multi 专门化分配（doc/refactor/55 §14 A3 / §8.3），"
                        + "构建期临时容器只允许出现在 RpcInterceptorChain#freeze/bind");
        rule.check(transportClasses);
    }
}
