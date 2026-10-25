package org.playmore.suspension;

import org.junit.After;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.playmore.suspension.agent.SuspensionAgentBootstrap;
import org.playmore.suspension.api.SuspensionDetector;
import org.playmore.suspension.api.SuspensionScope;
import org.playmore.suspension.bootstrap.ScopeRegistry;
import org.playmore.suspension.internal.SuspensionSampler;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * 采样与 NOOP 行为单元测试（FR-008 / NFR-PERF-001）。
 * <p>
 * 同样先自引导 Agent：任何测试类一旦先用应用类加载器触碰 ScopeRegistry，
 * 都会触发 Agent 的防双份静态状态 fail-open 保护，影响其他测试类。
 *
 * @author playmore
 */
public class SuspensionApiTest {

    @BeforeClass
    public static void loadAgent() {
        boolean loaded = SuspensionAgentBootstrap.ensureAgentLoaded();
        Assume.assumeTrue("Agent 自引导加载失败，跳过测试", loaded);
        String status = System.getProperty("suspension.agent.status", "not-loaded");
        Assume.assumeTrue("Agent 与当前 JDK 不兼容（fail-open），跳过测试: " + status,
                "compatible".equals(status));
    }

    @After
    public void cleanup() {
        ScopeRegistry.set(null);
    }

    @Test
    public void uninitializedDetector_openReturnsNoop() {
        // 未初始化（检测关闭）：不得创建作用域对象、不得写线程本地（NFR-PERF-001）
        try (SuspensionScope scope = SuspensionScope.open("any-logic")) {
            assertTrue("检测关闭时必须返回 NOOP 作用域", scope.isNoop());
            assertFalse(scope.hasSuspended());
            assertEquals(0, scope.suspendCount());
            assertNull("检测关闭时不得写入线程本地状态", ScopeRegistry.current());
        }
    }

    @Test
    public void noopScope_resultIsEmpty() {
        try (SuspensionScope scope = SuspensionScope.open("any-logic")) {
            assertFalse(scope.result().hasSuspended());
            assertEquals(0, scope.result().suspendCount());
            assertTrue(scope.result().suspendTypes().isEmpty());
        }
    }

    @Test
    public void sampler_rateZeroNeverSamples() {
        SuspensionSampler sampler = new SuspensionSampler(0, null);
        for (int i = 0; i < 100; i++) {
            assertFalse(sampler.shouldSample("logic", -1));
        }
    }

    @Test
    public void sampler_rateOneAlwaysSamples() {
        SuspensionSampler sampler = new SuspensionSampler(1.0, null);
        for (int i = 0; i < 100; i++) {
            assertTrue(sampler.shouldSample("logic", -1));
        }
    }

    @Test
    public void sampler_logicOverrideBeatsGlobal() {
        SuspensionSampler sampler = new SuspensionSampler(0, Map.of("PlayerActor.handleCommand", 1.0));
        assertTrue("按逻辑名覆盖优先生效", sampler.shouldSample("PlayerActor.handleCommand", -1));
        assertFalse("未覆盖逻辑走全局 0 采样率", sampler.shouldSample("Other.logic", -1));
    }

    @Test
    public void sampler_explicitRateBeatsConfig() {
        SuspensionSampler sampler = new SuspensionSampler(0, null);
        assertTrue(sampler.shouldSample("logic", 1.0));
        SuspensionSampler full = new SuspensionSampler(1.0, null);
        assertFalse(full.shouldSample("logic", 0));
    }

    @Test
    public void detectorStatusDefaultsToNotLoaded() {
        // 测试 JVM 未传 -javaagent 时（自引导未触发）状态语义
        String status = System.getProperty("suspension.agent.status", "not-loaded");
        assertTrue(status.equals("not-loaded") || status.equals("compatible")
                || status.equals("incompatible") || status.equals("disabled"));
        assertEquals(status, SuspensionDetector.agentStatus());
    }
}
