package org.playmore.game.arch;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.BeforeClass;
import org.junit.Test;

import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.junit.Assert.assertTrue;

/**
 * 业务模块对 gRPC 产物的引用约束，以及全局 split package 检查。
 * <p>
 * 放在 game 模块，因为它的测试 classpath 同时能看到 core / transport / api / game
 * 四层的编译产物，是做「跨模块」断言成本最低的位置。
 *
 * @author playmore
 */
public class GrpcBindingArchTest {

    /** game 模块自己的编译产物 */
    private static JavaClasses gameClasses;

    /** classpath 上全部 org.playmore 类（core + transport + api + game） */
    private static JavaClasses allPlaymoreClasses;

    @BeforeClass
    public static void importClasses() throws URISyntaxException {
        Path testClassesDir = Path.of(
                GrpcBindingArchTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path mainClassesDir = testClassesDir.resolveSibling("classes");
        assertTrue("未找到编译产物目录: " + mainClassesDir, Files.isDirectory(mainClassesDir));

        ClassFileImporter importer = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS);
        gameClasses = importer.importPath(mainClassesDir);
        assertTrue("game 编译产物为空，架构规则会被空跑: " + mainClassesDir, gameClasses.size() > 0);

        allPlaymoreClasses = importer.importPackages("org.playmore");
        assertTrue("未扫到任何 org.playmore 类，split package 检查会失效",
                allPlaymoreClasses.size() > 0);
    }

    /**
     * 业务代码只允许引用「契约 / Sink / Client」三类名字。
     * <p>
     * {@code *ServiceService} / {@code *GrpcService} / {@code *GrpcClient} / {@code *Grpc}
     * 是 protoc 与 vertx-grpc 产出的底层绑定类，只应由传输层框架（
     * {@code ProviderFutureProxyFactory} / {@code RpcCallRuntime} 等）反射/启动期一次性使用。
     * 业务直接引用会把框架内部实现细节焊进业务代码，后续换 stub 生成方案就得全仓改。
     * <p>
     * 注意 {@code RpcGatewayServiceClient}（调用侧入口）是<b>允许</b>的 —— 它以
     * {@code Client} 结尾但不以 {@code GrpcClient} 结尾。
     */
    @Test
    public void business_must_not_reference_low_level_grpc_bindings() {
        ArchRule rule = noClasses()
                .should().dependOnClassesThat(LOW_LEVEL_GRPC_BINDING)
                .because("业务只允许引用 XxxService（契约）/ XxxSink（实现）/ XxxClient（调用）；"
                        + "底层绑定类由框架反射使用（见 AGENTS.md 与 docs/rpc-catalog.md）");
        rule.check(gameClasses);
    }

    private static final DescribedPredicate<JavaClass> LOW_LEVEL_GRPC_BINDING =
            new DescribedPredicate<>("gRPC 底层绑定类（*ServiceService / *GrpcService / *GrpcClient / *Grpc）") {
                @Override
                public boolean test(JavaClass javaClass) {
                    if (!javaClass.getPackageName().startsWith("org.playmore.common.transport.proto")) {
                        return false;
                    }
                    String name = javaClass.getSimpleName();
                    return name.endsWith("ServiceService")
                            || name.endsWith("GrpcService")
                            || name.endsWith("GrpcClient")
                            || name.endsWith("Grpc");
                }
            };

    /**
     * 禁止 split package —— 同一个 Java 包不得横跨两个 Maven 模块。
     * <p>
     * 模块三分「只改 artifactId、不改包名」的代价就是包名不再自带模块边界，
     * 因此必须由本测试守住：否则 classpath 语义混乱、IDE 跳转错乱、未来无法上 JPMS。
     * <p>
     * 实现上按类文件所在的产物根（{@code <module>/target/classes} 或 jar 名）判定归属模块。
     */
    @Test
    public void no_split_package_across_modules() {
        Map<String, Set<String>> packageToOrigins = new TreeMap<>();
        for (JavaClass javaClass : allPlaymoreClasses) {
            Optional<String> origin = originOf(javaClass);
            if (origin.isEmpty()) {
                continue;
            }
            packageToOrigins
                    .computeIfAbsent(javaClass.getPackageName(), k -> new TreeSet<>())
                    .add(origin.get());
        }

        StringBuilder violations = new StringBuilder();
        for (Map.Entry<String, Set<String>> e : packageToOrigins.entrySet()) {
            if (e.getValue().size() > 1) {
                violations.append("\n  ").append(e.getKey()).append(" 横跨: ").append(e.getValue());
            }
        }

        assertTrue("发现 split package（同一 Java 包横跨多个模块）：" + violations
                        + "\n请把类归到单一模块，或改包名区分（见 AGENTS.md 上锁规则）",
                violations.length() == 0);
    }

    /** 取类文件所属的产物根：模块目录名（reactor 构建）或 jar 文件名 */
    private static Optional<String> originOf(JavaClass javaClass) {
        if (javaClass.getSource().isEmpty()) {
            return Optional.empty();
        }
        String uri = javaClass.getSource().get().getUri().toString();
        int jarSep = uri.indexOf("!/");
        if (jarSep > 0) {
            String jarPart = uri.substring(0, jarSep);
            return Optional.of(jarPart.substring(jarPart.lastIndexOf('/') + 1));
        }
        // file:/.../<module>/target/classes/org/playmore/...
        int idx = uri.indexOf("/target/classes/");
        if (idx < 0) {
            return Optional.empty();
        }
        String modulePart = uri.substring(0, idx);
        int lastSlash = modulePart.lastIndexOf('/');
        return lastSlash < 0 ? Optional.empty() : Optional.of(modulePart.substring(lastSlash + 1));
    }
}
