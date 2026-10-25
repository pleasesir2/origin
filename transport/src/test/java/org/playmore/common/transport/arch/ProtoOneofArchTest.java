package org.playmore.common.transport.arch;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.BeforeClass;
import org.junit.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;

import static org.junit.Assert.assertTrue;

/**
 * Protobuf {@code oneof} 分支数架构红线测试。
 * <p>
 * <b>红线规则</b>：任何 proto 消息中的任意一个 {@code oneof}（不含 proto3 {@code optional}
 * 生成的 synthetic 单字段 oneof），其分支数不得超过 {@value #MAX_ONEOF_BRANCHES}（64）。
 * <p>
 * 原因：超大 {@code oneof}（如用单个 oneof 穷举上百种业务消息/组件）会导致生成的 Java Message/Builder
 * 类膨胀、switch 分派退化、跨模块耦合加剧；超过 64 分支的场景应改用 {@code cmd_id + bytes body}
 * 或按编号映射表承载。
 *
 * @author playmore
 */
public class ProtoOneofArchTest {

    public static final int MAX_ONEOF_BRANCHES = 64;

    private static JavaClasses allPlaymoreClasses;

    @BeforeClass
    public static void importClasses() {
        allPlaymoreClasses = new ClassFileImporter()
                .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
                .importPackages("org.playmore");
        assertTrue("未扫到任何 org.playmore 类，proto oneof 红线检查会失效",
                allPlaymoreClasses.size() > 0);
    }

    @Test
    public void proto_message_oneof_branches_must_not_exceed_64() {
        StringBuilder violations = new StringBuilder();
        int checkedMessages = 0;

        for (JavaClass javaClass : allPlaymoreClasses) {
            if (!javaClass.isAssignableTo(Message.class)
                    || javaClass.isInterface()
                    || javaClass.getModifiers().contains(com.tngtech.archunit.core.domain.JavaModifier.ABSTRACT)) {
                continue;
            }
            try {
                Class<?> clazz = Class.forName(javaClass.getFullName());
                if (!Message.class.isAssignableFrom(clazz) || Modifier.isAbstract(clazz.getModifiers())) {
                    continue;
                }
                Method getDescriptor = clazz.getMethod("getDescriptor");
                if (!Modifier.isStatic(getDescriptor.getModifiers())) {
                    continue;
                }
                Object descObj = getDescriptor.invoke(null);
                if (!(descObj instanceof Descriptors.Descriptor descriptor)) {
                    continue;
                }
                checkedMessages++;
                for (Descriptors.OneofDescriptor oneof : descriptor.getRealOneofs()) {
                    int branchCount = oneof.getFieldCount();
                    if (branchCount > MAX_ONEOF_BRANCHES) {
                        violations.append(String.format(
                                "%n  - %s (proto: %s) 的 oneof '%s' 分支数为 %d，超过上限 %d",
                                clazz.getName(), descriptor.getFullName(),
                                oneof.getName(), branchCount, MAX_ONEOF_BRANCHES));
                    }
                }
            } catch (NoSuchMethodException ignored) {
                // Builder 或非标准生成类跳过
            } catch (Exception e) {
                violations.append(String.format("%n  - 无法检查 proto 类 %s: %s",
                        javaClass.getFullName(), e.getMessage()));
            }
        }

        assertTrue("至少应扫描到 1 个 Protobuf Message 类，实际: " + checkedMessages, checkedMessages > 0);
        assertTrue("发现违反「proto 消息 oneof 分支数 <= " + MAX_ONEOF_BRANCHES + "」架构红线的定义：" + violations,
                violations.length() == 0);
    }
}
