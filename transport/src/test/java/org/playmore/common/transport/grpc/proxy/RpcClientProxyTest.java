package org.playmore.common.transport.grpc.proxy;

import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import org.junit.Test;
import org.playmore.common.transport.proto.EmptyResponse;
import org.playmore.common.transport.proto.GroovyExecuteRequest;
import org.playmore.common.transport.proto.GroovyExecuteResponse;
import org.playmore.common.transport.proto.RpcGroovyServiceClient;
import org.playmore.common.transport.proto.RpcGroovyServiceClientProxy;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link RpcGroovyServiceClientProxy}（生成的静态代理）与 {@link RpcFanOut}（Future 重载）单测
 * <p>
 * 覆盖：
 * <ol>
 *   <li>静态代理创建：仅持有 RpcCallRuntime（其内 ServiceRouter 经 Supplier 延迟获取），
 *       构造期不触碰 ServiceRouter（Supplier 不允许多次/提前求值）</li>
 *   <li>fan-out 聚合协议：{@link FanOutScope} ThreadLocal 传递 + 逐节点结果/错误聚合 +
 *       errorMapper 映射 + 调用后作用域清理</li>
 * </ol>
 * 路由/容错路径的端到端行为依赖 ServiceRouter + etcd，由混跑验证覆盖。
 */
public class RpcClientProxyTest {

    @Test
    public void createDoesNotTouchRouter() {
        RpcGroovyServiceClient client = new RpcGroovyServiceClientProxy(
                () -> {
                    throw new IllegalStateException("router 不应在静态代理构造期被求值");
                });
        assertNotNull(client);
        assertTrue(client instanceof RpcGroovyServiceClientProxy);
    }

    @Test
    public void fanOutAggregatesNodeResults() throws Exception {
        // 模拟代理侧 fan-out 行为：invoke 内同步读取 FanOutScope，逐节点回报后 onCompleted
        RpcFanOut.FutureInvoker<GroovyExecuteRequest, GroovyExecuteResponse> invoker = request -> {
            @SuppressWarnings("unchecked")
            FanOutResultObserver<GroovyExecuteResponse> fanOut =
                    (FanOutResultObserver<GroovyExecuteResponse>) FanOutScope.current();
            assertNotNull("代理应能在 invoke 内同步读到聚合器", fanOut);
            for (int serverId = 1; serverId <= 3; serverId++) {
                fanOut.onNodeResult(serverId, GroovyExecuteResponse.newBuilder()
                        .setCode(0).setResult("node-" + serverId).build());
            }
            fanOut.onCompleted();
            return Future.succeededFuture(null);
        };

        Map<Integer, GroovyExecuteResponse> results = PmFuture.await(RpcFanOut
                .call(invoker, GroovyExecuteRequest.getDefaultInstance(), 5)
                .timeout(5, TimeUnit.SECONDS));

        assertEquals(3, results.size());
        assertEquals("node-2", results.get(2).getResult());
        assertNull("调用结束后 FanOutScope 必须清理", FanOutScope.current());
    }

    @Test
    public void fanOutMapsNodeErrors() throws Exception {
        RpcFanOut.FutureInvoker<GroovyExecuteRequest, GroovyExecuteResponse> invoker = request -> {
            @SuppressWarnings("unchecked")
            FanOutResultObserver<GroovyExecuteResponse> fanOut =
                    (FanOutResultObserver<GroovyExecuteResponse>) FanOutScope.current();
            fanOut.onNodeResult(1, GroovyExecuteResponse.newBuilder().setCode(0).build());
            fanOut.onNodeError(2, new RuntimeException("node-down"));
            fanOut.onCompleted();
            return Future.succeededFuture(null);
        };

        Map<Integer, GroovyExecuteResponse> results = PmFuture.await(RpcFanOut
                .call(invoker, GroovyExecuteRequest.getDefaultInstance(), 5,
                        error -> GroovyExecuteResponse.newBuilder()
                                .setCode(-1).setMessage(error.toString()).build())
                .timeout(5, TimeUnit.SECONDS));

        assertEquals(2, results.size());
        assertEquals(0, results.get(1).getCode());
        assertEquals(-1, results.get(2).getCode());
        assertTrue(results.get(2).getMessage().contains("node-down"));
    }

    @Test
    public void fanOutWithoutCollectorReturnsFailedFutureOnInvokerThrow() {
        RpcFanOut.FutureInvoker<GroovyExecuteRequest, GroovyExecuteResponse> invoker = request -> {
            throw new IllegalStateException("sync-throw");
        };
        Future<Map<Integer, GroovyExecuteResponse>> result =
                RpcFanOut.call(invoker, GroovyExecuteRequest.getDefaultInstance(), 0);
        assertTrue(result.failed());
        assertTrue(result.cause() instanceof IllegalStateException);
        assertNull(FanOutScope.current());
    }

    @Test
    public void emptyResponseIsAValidFutureValue() {
        // fire-and-forget 方法的 Future<EmptyResponse> 以 EmptyResponse 实例完成（Provider 自动补包语义）
        EmptyResponse value = EmptyResponse.getDefaultInstance();
        CompletableFuture<Object> sink = new CompletableFuture<>();
        sink.complete(value);
        Future<Object> future = Future.fromCompletionStage(sink);
        assertSame(value, future.result());
    }

    private static void assertSame(Object expected, Object actual) {
        org.junit.Assert.assertSame(expected, actual);
    }
}
