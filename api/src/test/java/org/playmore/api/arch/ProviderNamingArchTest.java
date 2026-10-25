package org.playmore.api.arch;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.BeforeClass;
import org.junit.Test;

import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static org.junit.Assert.assertTrue;

/**
 * Provider 端实现类的命名与契约约束。
 * <p>
 * 「同一角色用同一后缀」：Provider 端契约实现一律以 {@code Provider} 结尾 ——
 * 无论它是 {@code RpcCodeGenerator} 生成的分发骨架（{@code transport/.../grpc/provider/}），
 * 还是 {@code dispatch = none} 时的手写实现（{@code api/.../rpc/provider/}）。
 * <p>
 * 这条规则解决一个真实的可读性问题：这两类类在 IDE 的类型层次里并排出现，
 * 若一个叫 {@code XxxServiceProvider}、另一个叫 {@code XxxServiceImpl}，
 * 就无法从名字判断谁是「服务端实现」。万能的 {@code Impl} 后缀在此明确禁止。
 *
 * @author playmore
 */
public class ProviderNamingArchTest {

    private static JavaClasses apiClasses;

    @BeforeClass
    public static void importApiClasses() throws URISyntaxException {
        Path testClassesDir = Path.of(
                ProviderNamingArchTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path mainClassesDir = testClassesDir.resolveSibling("classes");
        assertTrue("未找到编译产物目录: " + mainClassesDir, Files.isDirectory(mainClassesDir));

        apiClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPath(mainClassesDir);
        assertTrue("api 编译产物为空，架构规则会被空跑: " + mainClassesDir, apiClasses.size() > 0);
    }

    /**
     * {@code api.rpc.provider} 包下的类必须以 {@code Provider} 结尾。
     * <p>
     * 该包放的是 {@code dispatch = none} 的服务（Groovy / Hotfix）的手写 Provider 实现，
     * 与 transport 模块里生成的 {@code *Provider} 骨架是同一角色。
     */
    @Test
    public void hand_written_providers_must_be_named_provider() {
        ArchRule rule = classes()
                .that().resideInAPackage("org.playmore.api.rpc.provider")
                .should().haveSimpleNameEndingWith("Provider")
                .because("Provider 端契约实现统一以 Provider 结尾（禁止万能的 Impl 后缀），"
                        + "与 transport 生成的 *Provider 骨架保持同一后缀（见 AGENTS.md §4）");
        rule.check(apiClasses);
    }

    /**
     * {@code api.rpc.provider} 包下的类必须实现 gRPC 契约接口。
     * <p>
     * 启动期 {@code ProviderFutureProxyFactory} 会做 {@code contractInterface.isInstance(impl)}
     * 校验，绑定不上就抛异常；本测试把同一约束提前到测试期，且不需要起服务。
     */
    @Test
    public void hand_written_providers_must_implement_grpc_contract() {
        ArchRule rule = classes()
                .that().resideInAPackage("org.playmore.api.rpc.provider")
                .should().beAssignableTo(
                        com.tngtech.archunit.base.DescribedPredicate.describe(
                                "gRPC 契约接口（org.playmore.common.transport.proto.Rpc*Service）",
                                javaClass -> javaClass.getPackageName().equals("org.playmore.common.transport.proto")
                                        && javaClass.isInterface()
                                        && javaClass.getSimpleName().startsWith("Rpc")
                                        && javaClass.getSimpleName().endsWith("Service")))
                .because("Provider 实现必须 implements 契约接口，否则启动期 "
                        + "ProviderFutureProxyFactory 的 isInstance 校验会失败");
        rule.check(apiClasses);
    }
}
