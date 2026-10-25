package org.playmore.api.rpc;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.junit.After;
import org.junit.Test;
import org.playmore.api.exception.GameError;
import org.playmore.api.handler.BaseFutureHandler;
import org.playmore.api.handler.abs.BaseVoidHandler;
import org.playmore.api.rpc.dispatch.RpcHandlerBinding;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * {@link RpcCmdExecutor} 单元测试：返回值契约（B4，doc/48 §12 修正）+ P1 双入口
 * （doc/refactor/48 §7.2、§17.2）。
 * <ul>
 *   <li>{@link BaseFutureHandler} → {@code run()} 内 {@code onCompletion()}
 *       填充 {@code response}，executor 返回非 null 的 {@link RpcResponse}
 *       （code + payload）—— <b>注意</b>：{@code BaseReturnHandler} 直接子类
 *       （未继承 BaseFutureHandler）不会填充 response，executor 返回 null；</li>
 *   <li>无回包 handler（{@code BaseVoidHandler}）→ 返回 null；</li>
 *   <li>统一执行入口 {@code execute(binding, request, actor)}：显式 actor 直通、
 *       actor 传 null 也可执行（虚拟路径）；</li>
 *   <li>EventBus 兼容入口 {@code execute(envelope)}：经 BindingResolver 解析 binding，
 *       信封 rsCmd 与 binding rsCmd 漂移时以 binding 为准（warn 不失败）；</li>
 *   <li>cmdId 未注册（resolver 返回 null）→ 返回 null 且不抛异常；</li>
 *   <li>业务线程（含虚拟线程）同步消费：execute 返回即代表 handler 已执行完、
 *       response 已填充（供 {@code VirtualRpcExecutor} 的 await 编排依赖）。</li>
 * </ul>
 */
public class RpcCmdExecutorTest {

    /**
     * 有回包测试 handler：response() 返回固定 proto。
     * <p>
     * 必须继承 {@link BaseFutureHandler}（而非 {@code BaseReturnHandler}）——
     * 只有前者的 {@code onCompletion()} 会填充 {@code response} 字段。
     */
    static class TestFutureHandler extends BaseFutureHandler<RpcRequest> {
        boolean ran;

        /** 暴露 protected rsCmd 供跨包测试断言（initCmd 应写入 binding 的 rsCmd） */
        int boundRsCmd() {
            return rsCmd;
        }

        @Override
        protected RpcRequest response() {
            ran = true;
            return RpcRequest.newBuilder().setCmdId(42).setRoleId(10001).build();
        }

        @Override
        public void handleInvokeThrowable(Throwable t) {
            // 测试路径不应触发
            throw new AssertionError("handler 执行异常", t);
        }
    }

    /**
     * 无回包测试 handler。
     */
    static class TestVoidHandler extends BaseVoidHandler {
        boolean ran;

        @Override
        protected void action() {
            ran = true;
        }
    }

    @After
    public void tearDown() {
        RpcCmdExecutor.clearResolver();
    }

    /** 为单个 handler 实例（每次执行返回同一实例，供测试断言）构造 binding resolver */
    private static void registerSingleton(int rqCmd, int rsCmd, Object handler) {
        RpcCmdExecutor.registerResolver(cmd -> {
            if (cmd != rqCmd || handler == null) {
                return null;
            }
            @SuppressWarnings("unchecked")
            org.playmore.api.handler.BaseRpcHandler h =
                    (org.playmore.api.handler.BaseRpcHandler) handler;
            return new RpcHandlerBinding(rqCmd, rsCmd, h.getClass().getSimpleName(),
                    h.getClass(), () -> h, null);
        });
    }

    @Test
    public void shouldReturnRpcResponseForFutureHandler() throws Exception {
        TestFutureHandler handler = new TestFutureHandler();
        registerSingleton(1101, 1102, handler);

        RpcRequest request = RpcRequest.newBuilder().setCmdId(1101).setRoleId(10001).build();
        Object result = RpcCmdExecutor.execute(new RpcCmdEnvelope(1101, 1102, request));

        assertTrue("handler 应已执行", handler.ran);
        assertNotNull("BaseFutureHandler 应返回 RpcResponse", result);
        assertTrue(result instanceof RpcResponse);

        RpcResponse response = (RpcResponse) result;
        assertEquals(GameError.OK.getCode(), response.getCode());
        ByteString body = TransportBody.of(response);
        assertTrue("应携带 rsPb body", body.size() > 0);
        RpcRequest rsPb = RpcRequest.parseFrom(body);
        assertEquals(42, rsPb.getCmdId());
        assertEquals(10001, rsPb.getRoleId());
    }

    /**
     * 统一执行入口：显式传 actor（可为 null），同一线程内创建 + 执行。
     */
    @Test
    public void shouldExecuteFromBindingWithExplicitActor() {
        TestFutureHandler handler = new TestFutureHandler();
        RpcHandlerBinding binding = new RpcHandlerBinding(1101, 1102,
                handler.getClass().getSimpleName(), handler.getClass(), () -> handler, null);

        RpcRequest request = RpcRequest.newBuilder().setCmdId(1101).setRoleId(10001).build();
        RpcResponse response = RpcCmdExecutor.execute(binding, request, null);

        assertTrue("handler 应已执行", handler.ran);
        assertNotNull("BaseFutureHandler 应返回 RpcResponse", response);
        assertEquals(GameError.OK.getCode(), response.getCode());
        assertEquals("initCmd 应写入 binding 的 rsCmd", 1102, handler.boundRsCmd());
    }

    /**
     * EventBus 兼容入口的信封 rsCmd 漂移：以冻结 binding 为准（warn 不失败）。
     */
    @Test
    public void shouldPreferBindingRsCmdWhenEnvelopeStale() {
        TestFutureHandler handler = new TestFutureHandler();
        registerSingleton(1101, 1102, handler);

        // 信封 rsCmd=9999 与 binding rsCmd=1102 漂移（热更后旧信封）
        RpcResponse response = RpcCmdExecutor.execute(new RpcCmdEnvelope(1101, 9999,
                RpcRequest.newBuilder().setCmdId(1101).build()));

        assertNotNull("漂移信封仍应执行并返回", response);
        assertEquals("handler 收到的 rsCmd 应来自 binding", 1102, handler.boundRsCmd());
    }

    /**
     * 业务线程同步消费契约：execute 返回时 handler 已执行完、response 已填充。
     * <p>
     * 虚拟线程是 {@code VirtualRpcExecutor}（doc/refactor/47）的实际执行载体 ——
     * 在虚拟线程上消费必须同样成立（executor 无 ThreadLocal / EventLoop 依赖，
     * 纯同步调用语义）。
     */
    @Test
    public void shouldFillResponseWhenConsumedOnVirtualThread() throws Exception {
        TestFutureHandler handler = new TestFutureHandler();
        registerSingleton(1101, 1102, handler);

        RpcRequest request = RpcRequest.newBuilder().setCmdId(1101).setRoleId(10001).build();
        Object[] holder = new Object[1];
        Thread.ofVirtual().start(() ->
                holder[0] = RpcCmdExecutor.execute(new RpcCmdEnvelope(1101, 1102, request))).join();

        assertTrue("handler 应已执行", handler.ran);
        assertNotNull("虚拟线程消费后应返回非 null", holder[0]);
        assertTrue(holder[0] instanceof RpcResponse);
        assertEquals(GameError.OK.getCode(), ((RpcResponse) holder[0]).getCode());
    }

    @Test
    public void shouldReturnNullForVoidHandler() {
        TestVoidHandler handler = new TestVoidHandler();
        registerSingleton(9301, 0, handler);

        Object result = RpcCmdExecutor.execute(
                new RpcCmdEnvelope(9301, 0, RpcRequest.getDefaultInstance()));

        assertTrue("handler 应已执行", handler.ran);
        assertNull("无回包 handler 应返回 null", result);
    }

    @Test
    public void shouldReturnNullWhenCmdNotRegistered() {
        registerSingleton(1101, 1102, null);

        Object result = RpcCmdExecutor.execute(
                new RpcCmdEnvelope(9999, 0, RpcRequest.getDefaultInstance()));

        assertNull("未注册 cmdId 应返回 null", result);
    }

    @Test
    public void shouldReturnNullWhenResolverCleared() {
        TestFutureHandler handler = new TestFutureHandler();
        registerSingleton(1101, 1102, handler);
        RpcCmdExecutor.clearResolver();

        Object result = RpcCmdExecutor.execute(
                new RpcCmdEnvelope(1101, 1102, RpcRequest.getDefaultInstance()));

        assertNull("resolver 清理后（组件 stop / teardown）应返回 null", result);
    }

    /**
     * binding.create 每次 factory 调用产生新实例（真实运行语义：每请求新 handler）。
     */
    @Test
    public void shouldCreateNewHandlerInstancePerRequest() {
        RpcHandlerBinding binding = new RpcHandlerBinding(1101, 1102,
                TestFutureHandler.class.getSimpleName(), TestFutureHandler.class,
                TestFutureHandler::new, null);

        RpcRequest request = RpcRequest.newBuilder().setCmdId(1101).build();
        var h1 = (TestFutureHandler) binding.create(request);
        var h2 = binding.create(request);

        assertTrue("create 出的应为工厂新实例", h1 != h2);
        assertEquals("binding.rsCmd 应写进 handler", 1102, h1.boundRsCmd());
    }
}
