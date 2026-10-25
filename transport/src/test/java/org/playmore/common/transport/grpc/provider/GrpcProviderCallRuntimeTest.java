package org.playmore.common.transport.grpc.provider;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.MultiMap;
import io.vertx.core.Promise;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.GrpcServerResponse;
import org.junit.Test;
import org.playmore.common.transport.grpc.GrpcServiceBinding;
import org.playmore.common.transport.proto.EmptyResponse;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.RpcResponse;

import java.lang.reflect.Proxy;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * {@link GrpcProviderCallRuntime} 回包契约行为测试（doc/refactor/48 §5）。
 * <p>
 * 用 JDK 动态代理桩 {@link GrpcServerRequest} / {@link GrpcServerResponse}，
 * 只实现热路径用到的方法（headers / response / handler / end / status / statusMessage）。
 * <ul>
 *   <li>ACK_ONLY：契约返回 null Future → 自动补 EmptyResponse（cast 语义）；</li>
 *   <li>ACK_ONLY：业务异常 → 只记日志、补 EmptyResponse（防 hang）；</li>
 *   <li>ACK_ONLY：未准入（{@link RpcRejectedException}）→ UNAVAILABLE 终止
 *       （「未接受」与「已接受」显式区分，doc/48 §6.5.2）；</li>
 *   <li>REQUIRED：Future 完成 → 回包；失败 → 状态码终止；null Future → INTERNAL。</li>
 * </ul>
 */
public class GrpcProviderCallRuntimeTest {

    // ==================== 测试桩 ====================

    /** 响应桩：记录 end 的消息 / status / statusMessage */
    static final class ResponseSink {
        Object endedMessage;
        GrpcStatus status;
        String statusMessage;
        final Promise<Void> ended = Promise.promise();

        @SuppressWarnings("unchecked")
        GrpcServerResponse<RpcRequest, RpcResponse> proxy() {
            return (GrpcServerResponse<RpcRequest, RpcResponse>) Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class[]{GrpcServerResponse.class},
                    (proxy, method, args) -> {
                        switch (method.getName()) {
                            case "status" -> {
                                status = (GrpcStatus) args[0];
                                return proxy;
                            }
                            case "statusMessage" -> {
                                statusMessage = (String) args[0];
                                return proxy;
                            }
                            case "end" -> {
                                if (args != null && args.length == 1 && args[0] != null) {
                                    endedMessage = args[0];
                                }
                                ended.complete();
                                return Future.succeededFuture();
                            }
                            default -> {
                                return null;
                            }
                        }
                    });
        }
    }

    /** 请求桩：headers + response + handler(Supplier) 消息投递 */
    @SuppressWarnings("unchecked")
    private static <Req> GrpcServerRequest<Req, RpcResponse> requestStub(ResponseSink sink, Req message) {
        return (GrpcServerRequest<Req, RpcResponse>) Proxy.newProxyInstance(
                GrpcProviderCallRuntimeTest.class.getClassLoader(),
                new Class[]{GrpcServerRequest.class, io.vertx.grpc.common.GrpcMessage.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "headers" -> {
                            return MultiMap.caseInsensitiveMultiMap();
                        }
                        case "response" -> {
                            return sink.proxy();
                        }
                        case "handler" -> {
                            Handler<Req> consumer = (Handler<Req>) args[0];
                            consumer.handle(message);
                            return proxy;
                        }
                        default -> {
                            return null;
                        }
                    }
                });
    }

    /** 等待回包完成（end() 写出后 promise 完成） */
    private static void awaitEnded(ResponseSink sink) throws Exception {
        sink.ended.future().toCompletionStage().toCompletableFuture().get(2, TimeUnit.SECONDS);
    }

    /** 触发绑定 handler 的完整入口（模拟一次 gRPC 请求到达） */
    private static ResponseSink fireOnce(Function<RpcRequest, Future<RpcResponse>> contract,
                                         GrpcProviderCallRuntime.ReplyMode mode,
                                         RpcRequest message) {
        GrpcServiceBinding.MethodBinding<RpcRequest, RpcResponse> binding = GrpcProviderCallRuntime.bind(
                io.vertx.grpc.common.ServiceName.create("test", "Test"),
                io.vertx.grpc.common.ServiceMethod.server(
                        io.vertx.grpc.common.ServiceName.create("test", "Test"),
                        "Test", io.vertx.grpc.common.GrpcMessageEncoder.encoder(),
                        io.vertx.grpc.common.GrpcMessageDecoder.decoder(RpcRequest.parser())),
                mode, contract);
        ResponseSink sink = new ResponseSink();
        binding.handler().handle(requestStub(sink, message));
        return sink;
    }

    // ==================== ACK_ONLY ====================

    @Test
    public void ackOnlyNullFutureAutoRepliesEmpty() throws Exception {
        ResponseSink sink = fireOnce(req -> null,
                GrpcProviderCallRuntime.ReplyMode.ACK_ONLY, RpcRequest.getDefaultInstance());

        awaitEnded(sink);
        assertNotNull("null Future（fire-and-forget）应自动补 EmptyResponse", sink.endedMessage);
        assertEquals(EmptyResponse.getDefaultInstance(), sink.endedMessage);
        assertEquals("正常 ACK 不带错误状态", null, sink.status);
    }

    @Test
    public void ackOnlyBusinessExceptionStillAcksEmpty() throws Exception {
        ResponseSink sink = fireOnce(req -> {
            throw new IllegalStateException("business boom");
        }, GrpcProviderCallRuntime.ReplyMode.ACK_ONLY, RpcRequest.getDefaultInstance());

        awaitEnded(sink);
        assertEquals("业务异常只记日志，仍补 EmptyResponse（防调用方 hang）",
                EmptyResponse.getDefaultInstance(), sink.endedMessage);
    }

    @Test
    public void ackOnlyRejectionTerminatesUnavailable() throws Exception {
        ResponseSink sink = fireOnce(req -> {
            throw new RpcRejectedException("overload");
        }, GrpcProviderCallRuntime.ReplyMode.ACK_ONLY, RpcRequest.getDefaultInstance());

        awaitEnded(sink);
        assertEquals("未准入必须 UNAVAILABLE 终止（与已接受区分，doc/48 §6.5.2）",
                GrpcStatus.UNAVAILABLE, sink.status);
        assertNotNull("状态消息应携带拒绝原因", sink.statusMessage);
        assertTrue(sink.statusMessage.contains("overload"));
    }

    @Test
    public void ackOnlyFailedFutureStillAcksEmpty() throws Exception {
        ResponseSink sink = fireOnce(req -> Future.failedFuture(new IllegalStateException("async boom")),
                GrpcProviderCallRuntime.ReplyMode.ACK_ONLY, RpcRequest.getDefaultInstance());

        awaitEnded(sink);
        assertEquals("已接受后的异步失败不改变 ACK 语义（只观测）",
                EmptyResponse.getDefaultInstance(), sink.endedMessage);
    }

    // ==================== REQUIRED ====================

    @Test
    public void requiredFutureCompletionRepliesMessage() throws Exception {
        RpcResponse expected = RpcResponse.newBuilder().setCode(200).build();
        ResponseSink sink = fireOnce(req -> Future.succeededFuture(expected),
                GrpcProviderCallRuntime.ReplyMode.REQUIRED, RpcRequest.getDefaultInstance());

        awaitEnded(sink);
        assertEquals("Future 完成即回包", expected, sink.endedMessage);
        assertEquals(null, sink.status);
    }

    @Test
    public void requiredFailureTerminatesInternal() throws Exception {
        ResponseSink sink = fireOnce(req -> Future.failedFuture(new IllegalStateException("boom")),
                GrpcProviderCallRuntime.ReplyMode.REQUIRED, RpcRequest.getDefaultInstance());

        awaitEnded(sink);
        assertEquals("异步失败按状态码终止（兜底 INTERNAL）", GrpcStatus.INTERNAL, sink.status);
    }

    @Test
    public void requiredNullFutureTerminatesInternal() throws Exception {
        ResponseSink sink = fireOnce(req -> null,
                GrpcProviderCallRuntime.ReplyMode.REQUIRED, RpcRequest.getDefaultInstance());

        awaitEnded(sink);
        assertEquals("null Future 属编程错误 → INTERNAL 终止", GrpcStatus.INTERNAL, sink.status);
    }

    @Test
    public void requiredBusinessExceptionTerminatesInternal() throws Exception {
        ResponseSink sink = fireOnce(req -> {
            throw new IllegalStateException("sync boom");
        }, GrpcProviderCallRuntime.ReplyMode.REQUIRED, RpcRequest.getDefaultInstance());

        awaitEnded(sink);
        assertEquals("同步业务异常 → INTERNAL 终止（防 hang）", GrpcStatus.INTERNAL, sink.status);
    }
}
