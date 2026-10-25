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
 * <p>Server side ServiceMethod constants of the RpcHotfixService gRPC service.</p>
 * <p>4.5 自持产物：框架反射读取 {@link #SERVICE_NAME} / {@link #SERVICE_DESCRIPTOR}
 * / {@link #all()}（启动期一次性），请求热路径经 {@link #bind(Object)}
 * 生成的类型化方法引用直调（零反射）；业务禁止直接引用（GrpcBindingArchTest 上锁）。</p>
 */
public final class RpcHotfixServiceGrpcService {

  private RpcHotfixServiceGrpcService() {
  }

  /**
   * RpcHotfixService service name.
   */
  public static final ServiceName SERVICE_NAME = ServiceName.create("playmore.transport", "RpcHotfixService");

  /**
   * RpcHotfixService service descriptor.
   */
  public static final Descriptors.ServiceDescriptor SERVICE_DESCRIPTOR = TransportProto.getDescriptor().findServiceByName("RpcHotfixService");

  /**
   * RpcHotfixService contract interface (startup-time type check target).
   */
  public static final Class<org.playmore.common.transport.proto.RpcHotfixService> CONTRACT_TYPE = org.playmore.common.transport.proto.RpcHotfixService.class;

  /**
   * Compile protobuf RPC server service method.
   */
  public static final ServiceMethod<org.playmore.common.transport.proto.HotfixCompileRequest, org.playmore.common.transport.proto.HotfixCompileResponse> Compile = ServiceMethod.server(
    SERVICE_NAME,
    "Compile",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.HotfixCompileRequest.parser()));

  /**
   * Apply protobuf RPC server service method.
   */
  public static final ServiceMethod<org.playmore.common.transport.proto.HotfixApplyRequest, org.playmore.common.transport.proto.HotfixApplyResponse> Apply = ServiceMethod.server(
    SERVICE_NAME,
    "Apply",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.HotfixApplyRequest.parser()));

  /**
   * Revert protobuf RPC server service method.
   */
  public static final ServiceMethod<org.playmore.common.transport.proto.HotfixRevertRequest, org.playmore.common.transport.proto.HotfixApplyResponse> Revert = ServiceMethod.server(
    SERVICE_NAME,
    "Revert",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.HotfixRevertRequest.parser()));

  /**
   * Query protobuf RPC server service method.
   */
  public static final ServiceMethod<org.playmore.common.transport.proto.HotfixQueryRequest, org.playmore.common.transport.proto.HotfixQueryResponse> Query = ServiceMethod.server(
    SERVICE_NAME,
    "Query",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.HotfixQueryRequest.parser()));

  /**
   * @return a mutable list of the known protobuf RPC server service methods.
   */
  public static java.util.List<ServiceMethod<?, ?>> all() {
    java.util.List<ServiceMethod<?, ?>> all = new ArrayList<>();
    all.add(Compile);
    all.add(Apply);
    all.add(Revert);
    all.add(Query);
    return all;
  }

  /**
   * Typed binding: wires the contract implementation to every method
   * (doc/48 §5). Hot path invokes the contract via direct method references —
   * zero reflection. Called once at startup by ProviderFutureProxyFactory.
   */
  public static GrpcServiceBinding bind(Object impl) {
    org.playmore.common.transport.proto.RpcHotfixService service = CONTRACT_TYPE.cast(impl);
    return new GrpcServiceBinding(
            SERVICE_NAME,
            SERVICE_DESCRIPTOR,
            java.util.List.of(
                    GrpcProviderCallRuntime.bind(
                            SERVICE_NAME, Compile, GrpcProviderCallRuntime.ReplyMode.REQUIRED, service::compile),
                    GrpcProviderCallRuntime.bind(
                            SERVICE_NAME, Apply, GrpcProviderCallRuntime.ReplyMode.REQUIRED, service::apply),
                    GrpcProviderCallRuntime.bind(
                            SERVICE_NAME, Revert, GrpcProviderCallRuntime.ReplyMode.REQUIRED, service::revert),
                    GrpcProviderCallRuntime.bind(
                            SERVICE_NAME, Query, GrpcProviderCallRuntime.ReplyMode.REQUIRED, service::query)));
  }
}
