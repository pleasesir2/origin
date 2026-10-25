package org.playmore.common.transport.grpc;

import com.google.protobuf.Descriptors;
import io.vertx.core.Handler;
import io.vertx.grpc.common.ServiceMethod;
import io.vertx.grpc.common.ServiceName;
import io.vertx.grpc.server.GrpcServer;
import io.vertx.grpc.server.GrpcServerRequest;

import java.util.List;

/**
 * Provider 端服务绑定元数据（Vert.x 4.5 形态）。
 * <p>
 * 5.x 时代 {@code ProviderFutureProxyFactory} 返回 {@code io.vertx.grpc.server.Service}
 * 并由 {@code GrpcServer.addService(...)} 一次性挂载；4.5 的 {@link GrpcServer} 没有
 * {@code Service} / {@code addService} 抽象，只能逐方法 {@code callHandler} 注册。
 * 本 record 即「待注册方法的集合」：由 {@code ProviderFutureProxyFactory} 构建，
 * 由 {@code GrpcTransportLauncher} 调 {@link #bind(GrpcServer)} 完成注册。
 *
 * @param serviceName gRPC 服务名（来自生成物 {@code Rpc*ServiceGrpcService.SERVICE_NAME}）
 * @param descriptor  proto 服务描述符（来自生成物 {@code SERVICE_DESCRIPTOR}）
 * @param bindings    逐方法绑定（ServiceMethod 常量 + 入口 handler）
 * @author playmore
 */
public record GrpcServiceBinding(ServiceName serviceName,
                                 Descriptors.ServiceDescriptor descriptor,
                                 List<MethodBinding<?, ?>> bindings) {

    /**
     * 单个 RPC 方法的绑定：ServiceMethod 常量 + 入口 handler。
     * <p>
     * 4.5 的 {@code GrpcServer.callHandler(ServiceMethod<Req, Resp>, Handler)} 是泛型方法，
     * 绑定在构建期完成泛型捕获，注册期零强转。
     */
    public record MethodBinding<Req, Resp>(ServiceMethod<Req, Resp> serviceMethod,
                                           Handler<GrpcServerRequest<Req, Resp>> handler) {

        /** 注册到 4.5 GrpcServer（逐方法 callHandler） */
        void register(GrpcServer server) {
            server.callHandler(serviceMethod, handler);
        }
    }

    /** 将全部方法绑定注册到 GrpcServer（4.5 无 addService，逐方法 callHandler） */
    public void bind(GrpcServer server) {
        for (MethodBinding<?, ?> binding : bindings) {
            binding.register(server);
        }
    }
}
