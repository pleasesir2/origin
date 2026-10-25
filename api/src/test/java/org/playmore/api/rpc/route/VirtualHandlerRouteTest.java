package org.playmore.api.rpc.route;

import org.junit.Test;
import org.playmore.api.handler.ActorIndependentRpcHandler;
import org.playmore.api.handler.abs.BaseVoidHandler;
import org.playmore.api.rpc.dispatch.RpcHandlerBinding;
import org.playmore.api.rpc.dispatch.VirtualCmdHandlerTarget;
import org.playmore.common.transport.grpc.execution.RpcExecutionSettings;
import org.playmore.common.transport.grpc.execution.RpcVirtualExecutionDomain;

import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * {@link VirtualHandlerRoute} 单元测试（doc/refactor/48 §6.3.2 / §17.2 P2 验收）。
 * <ul>
 *   <li>bind 校验 Handler 显式实现 {@link ActorIndependentRpcHandler}
 *       （未实现 → fail-fast 抛异常，禁止自动视为 Actor 无关）；</li>
 *   <li>实现 marker 的 handler bind 出 {@link VirtualCmdHandlerTarget}；</li>
 *   <li>构造参数防御：serviceTag 空 / busyCode=0 → IllegalArgumentException。</li>
 * </ul>
 */
public class VirtualHandlerRouteTest {

    /** 未实现 marker 的 handler（禁止绑定虚拟路由） */
    static class DependentHandler extends BaseVoidHandler {
        @Override
        protected void action() {
        }
    }

    /** 实现 marker 的 handler */
    static class IndependentHandler extends BaseVoidHandler implements ActorIndependentRpcHandler {
        @Override
        protected void action() {
        }
    }

    private static RpcVirtualExecutionDomain domain() {
        return new RpcVirtualExecutionDomain(new RpcExecutionSettings(4, 8, 100, 1000));
    }

    private static RpcHandlerBinding bindingOf(Class<? extends org.playmore.api.handler.BaseRpcHandler> type) {
        return new RpcHandlerBinding(1101, 0, type.getSimpleName(), type, () -> {
            try {
                return type.getDeclaredConstructor().newInstance();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }, null);
    }

    @Test
    public void bindFailsFastWhenHandlerNotActorIndependent() {
        VirtualHandlerRoute route = new VirtualHandlerRoute("test-virtual", domain(), "test-ops", 106);

        assertThrows("未实现 ActorIndependentRpcHandler 必须 fail-fast",
                IllegalStateException.class, () -> route.bind(bindingOf(DependentHandler.class)));
    }

    @Test
    public void bindReturnsVirtualTargetForMarkedHandler() {
        VirtualHandlerRoute route = new VirtualHandlerRoute("test-virtual", domain(), "test-ops", 106);

        Object target = route.bind(bindingOf(IndependentHandler.class));

        assertTrue("marked handler 应 bind 出 VirtualCmdHandlerTarget",
                target instanceof VirtualCmdHandlerTarget);
    }

    @Test
    public void constructorRejectsBlankServiceTag() {
        assertThrows(IllegalArgumentException.class,
                () -> new VirtualHandlerRoute("test-virtual", domain(), " ", 106));
    }

    @Test
    public void constructorRejectsZeroBusyCode() {
        assertThrows(IllegalArgumentException.class,
                () -> new VirtualHandlerRoute("test-virtual", domain(), "test-ops", 0));
    }
}
