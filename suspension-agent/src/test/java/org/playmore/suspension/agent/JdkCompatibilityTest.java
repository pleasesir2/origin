package org.playmore.suspension.agent;

import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * JDK 兼容性校验单元测试（§13.3）。
 * <p>
 * 校验策略已改为能力探测（虚拟线程运行时 + 方法签名），不再依赖厂商/版本白名单。
 *
 * @author playmore
 */
public class JdkCompatibilityTest {

    @Test
    public void currentJdkShouldBeCompatible() {
        // 当前 JDK 能跑虚拟线程 + 方法签名匹配 → 应该兼容
        JdkCompatibility.Result result = JdkCompatibility.verify();
        assertTrue("当前 JDK 应通过兼容性校验: " + result.summary(), result.compatible());
    }

    @Test
    public void virtualThreadRuntimeProbeShouldPass() {
        // 单独验证虚拟线程运行时探测
        java.util.List<String> reasons = new java.util.ArrayList<>();
        JdkCompatibility.verifyVirtualThreadRuntime(reasons);
        assertTrue("当前 JDK 虚拟线程探测应通过: " + reasons, reasons.isEmpty());
    }

    @Test
    public void methodSignaturesMustMatchRealJdk() {
        // 与当前 JDK 的真实 VirtualThread 结构比对（FR-002：方法签名变化时拒绝模糊插桩）
        java.util.List<String> reasons = new java.util.ArrayList<>();
        JdkCompatibility.verifyMethodSignatures(reasons);
        assertTrue("当前 JDK 方法签名应与插桩目标一致: " + reasons, reasons.isEmpty());
    }

    @Test
    public void continuationMustExist() {
        java.util.List<String> reasons = new java.util.ArrayList<>();
        JdkCompatibility.verifyContinuation(reasons);
        assertTrue("Continuation.yield 应存在: " + reasons, reasons.isEmpty());
    }
}
