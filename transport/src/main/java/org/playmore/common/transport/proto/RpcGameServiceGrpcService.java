// ⚠️ 自动生成代码 — 禁止手动修改！
// 源文件: playmore.rpc
// 生成器: RpcVertxStubGenerator（替代 vertx-grpc protoc 插件，4.5 自持产物）

package org.playmore.common.transport.proto;

import io.vertx.grpc.common.GrpcMessageDecoder;
import io.vertx.grpc.common.GrpcMessageEncoder;
import io.vertx.grpc.common.ServiceMethod;
import io.vertx.grpc.common.ServiceName;

import com.google.protobuf.Descriptors;

import java.util.ArrayList;

import org.playmore.common.transport.grpc.GrpcServiceBinding;
import org.playmore.common.transport.grpc.provider.GrpcProviderCallRuntime;

/**
 * <p>Server side ServiceMethod constants of the RpcGameService gRPC service.</p>
 * <p>4.5 自持产物：框架反射读取 {@link #SERVICE_NAME} / {@link #SERVICE_DESCRIPTOR}
 * / {@link #all()}（启动期一次性），请求热路径经 {@link #bind(Object)}
 * 生成的类型化方法引用直调（零反射）；业务禁止直接引用（GrpcBindingArchTest 上锁）。</p>
 */
public final class RpcGameServiceGrpcService {

  private RpcGameServiceGrpcService() {
  }

  /**
   * RpcGameService service name.
   */
  public static final ServiceName SERVICE_NAME = ServiceName.create("playmore.transport", "RpcGameService");

  /**
   * RpcGameService service descriptor.
   */
  public static final Descriptors.ServiceDescriptor SERVICE_DESCRIPTOR = TransportProto.getDescriptor().findServiceByName("RpcGameService");

  /**
   * RpcGameService contract interface (startup-time type check target).
   */
  public static final Class<org.playmore.common.transport.proto.RpcGameService> CONTRACT_TYPE = org.playmore.common.transport.proto.RpcGameService.class;

  /**
   * Cast protobuf RPC server service method.
   */
  public static final ServiceMethod<org.playmore.common.transport.proto.RpcRequest, org.playmore.common.transport.proto.EmptyResponse> Cast = ServiceMethod.server(
    SERVICE_NAME,
    "Cast",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.RpcRequest.parser()));

  /**
   * Call protobuf RPC server service method.
   */
  public static final ServiceMethod<org.playmore.common.transport.proto.RpcRequest, org.playmore.common.transport.proto.RpcResponse> Call = ServiceMethod.server(
    SERVICE_NAME,
    "Call",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.RpcRequest.parser()));

  /**
   * Broadcast protobuf RPC server service method.
   */
  public static final ServiceMethod<org.playmore.common.transport.proto.RpcRequest, org.playmore.common.transport.proto.EmptyResponse> Broadcast = ServiceMethod.server(
    SERVICE_NAME,
    "Broadcast",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.RpcRequest.parser()));

  /**
   * @return a mutable list of the known protobuf RPC server service methods.
   */
  public static java.util.List<ServiceMethod<?, ?>> all() {
    java.util.List<ServiceMethod<?, ?>> all = new ArrayList<>();
    all.add(Cast);
    all.add(Call);
    all.add(Broadcast);
    return all;
  }

  /**
   * Typed binding: wires the contract implementation to every method
   * (doc/48 §5). Hot path invokes the contract via direct method references —
   * zero reflection. Called once at startup by ProviderFutureProxyFactory.
   */
  public static GrpcServiceBinding bind(Object impl) {
    org.playmore.common.transport.proto.RpcGameService service = CONTRACT_TYPE.cast(impl);
    return new GrpcServiceBinding(
            SERVICE_NAME,
            SERVICE_DESCRIPTOR,
            java.util.List.of(
                    GrpcProviderCallRuntime.bind(
                            SERVICE_NAME, Cast, GrpcProviderCallRuntime.ReplyMode.ACK_ONLY, service::cast),
                    GrpcProviderCallRuntime.bind(
                            SERVICE_NAME, Call, GrpcProviderCallRuntime.ReplyMode.REQUIRED, service::call),
                    GrpcProviderCallRuntime.bind(
                            SERVICE_NAME, Broadcast, GrpcProviderCallRuntime.ReplyMode.ACK_ONLY, service::broadcast)));
  }
}
