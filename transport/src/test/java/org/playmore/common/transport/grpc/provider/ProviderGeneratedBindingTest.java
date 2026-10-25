package org.playmore.common.transport.grpc.provider;

import io.vertx.core.Future;
import org.junit.Test;
import org.playmore.common.transport.grpc.GrpcServiceBinding;
import org.playmore.common.transport.proto.EmptyResponse;
import org.playmore.common.transport.proto.RpcChatService;
import org.playmore.common.transport.proto.RpcChatServiceGrpcService;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * 生成物类型化绑定（{@code Rpc*ServiceGrpcService.bind(Object)} +
 * {@link GrpcProviderCallRuntime}）的装配契约测试（doc/refactor/48 §5 / §17.1）。
 * <ul>
 *   <li>{@code bind(impl)} 返回逐方法 {@link GrpcServiceBinding.MethodBinding}，
 *       方法数与契约一致、ServiceMethod 常量对应；</li>
 *   <li>非契约实现传入 → ClassCastException（启动期 fail-fast，不静默）；</li>
 *   <li>{@link ProviderFutureProxyFactory#create} 类型化路径优先（生成物有 bind
 *       即走零反射装配）。</li>
 * </ul>
 * 回包契约（ACK_ONLY 补 EmptyResponse / REQUIRED 回 Future / 未准入 UNAVAILABLE）
 * 的行为级验证在 {@code GrpcProviderCallRuntimeTest}。
 */
public class ProviderGeneratedBindingTest {

    /** 最小契约实现：全部方法返回固定结果 */
    private static final RpcChatService IMPL = new RpcChatService() {
        @Override
        public Future<EmptyResponse> cast(RpcRequest request) {
            return Future.succeededFuture(EmptyResponse.getDefaultInstance());
        }

        @Override
        public Future<RpcResponse> call(RpcRequest request) {
            return Future.succeededFuture(RpcResponse.newBuilder().setCode(200).build());
        }
    };

    @Test
    public void typedBindShouldWireAllContractMethods() {
        GrpcServiceBinding binding = RpcChatServiceGrpcService.bind(IMPL);

        assertNotNull(binding);
        assertSame(RpcChatServiceGrpcService.SERVICE_NAME, binding.serviceName());
        assertSame(RpcChatServiceGrpcService.SERVICE_DESCRIPTOR, binding.descriptor());
        assertEquals("逐方法绑定数应与契约方法数一致", 2, binding.bindings().size());
        // ServiceMethod 常量一一对应（cast / call）
        assertSame(RpcChatServiceGrpcService.Cast, binding.bindings().get(0).serviceMethod());
        assertSame(RpcChatServiceGrpcService.Call, binding.bindings().get(1).serviceMethod());
    }

    @Test
    public void typedBindShouldRejectForeignImplementation() {
        assertThrows("非契约实现必须启动期失败（不静默）",
                ClassCastException.class, () -> RpcChatServiceGrpcService.bind(new Object()));
    }

    @Test
    public void proxyFactoryShouldPreferTypedBindPath() {
        GrpcServiceBinding binding = ProviderFutureProxyFactory.create(
                RpcChatServiceGrpcService.class, IMPL);

        assertNotNull("类型化路径（生成物有 bind(Object)）应直接产出绑定", binding);
        assertEquals(2, binding.bindings().size());
        List<String> methodNames = binding.bindings().stream()
                .map(b -> b.serviceMethod().methodName()).toList();
        assertTrue(methodNames.contains("Cast"));
        assertTrue(methodNames.contains("Call"));
    }
}
