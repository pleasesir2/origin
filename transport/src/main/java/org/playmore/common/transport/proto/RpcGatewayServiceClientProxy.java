// ⚠️ 自动生成代码 — 禁止手动修改！
// 源文件: playmore.rpc
// 生成器: RpcVertxStubGenerator（替代 vertx-grpc protoc 插件，4.5 自持产物）

package org.playmore.common.transport.proto;

import com.google.protobuf.Descriptors;
import io.vertx.core.Future;

import org.playmore.common.transport.grpc.proxy.RpcCallRuntime;
import org.playmore.common.transport.grpc.proxy.RpcMethodHandle;
import org.playmore.common.transport.grpc.router.ServiceRouter;

import java.util.function.Supplier;

/**
 * <p>Static client proxy for the RpcGatewayService gRPC service (replaces the retired JDK dynamic proxy).</p>
 * <p>方法体只做类型化胶水：每方法一个 {@link RpcMethodHandle}（方法身份 +
 * 治理快照缓存槽，doc/refactor/55 §7）直传 {@link RpcCallRuntime}；
 * 业务 {@code @Inject} 注入 {@code RpcGatewayServiceClient} 契约接口，运行时实为本类实例。</p>
 */
public final class RpcGatewayServiceClientProxy implements RpcGatewayServiceClient {

  private final RpcCallRuntime runtime;

  private final RpcMethodHandle asyncMessageHandle;
  private final RpcMethodHandle batchAsyncMessageHandle;
  private final RpcMethodHandle disconnectHandle;
  private final RpcMethodHandle notifyServerOfflineHandle;

  private static final Descriptors.FieldDescriptor ROUTE_META_GatewayMessage =
      org.playmore.common.transport.proto.GatewayMessage.getDescriptor().findFieldByName("route_meta");

  private static final Descriptors.FieldDescriptor ROUTE_META_BatchGatewayMessage =
      org.playmore.common.transport.proto.BatchGatewayMessage.getDescriptor().findFieldByName("route_meta");

  private static final Descriptors.FieldDescriptor ROUTE_META_GatewayDisconnectRequest =
      org.playmore.common.transport.proto.GatewayDisconnectRequest.getDescriptor().findFieldByName("route_meta");

  private static final Descriptors.FieldDescriptor ROUTE_META_ServerOfflineNotice =
      org.playmore.common.transport.proto.ServerOfflineNotice.getDescriptor().findFieldByName("route_meta");

  public RpcGatewayServiceClientProxy(Supplier<ServiceRouter> routerSupplier) {
    this.runtime = new RpcCallRuntime("RpcGatewayService", routerSupplier);
    this.asyncMessageHandle = runtime.methodHandle("asyncMessage", RpcGatewayServiceGrpcClient.AsyncMessage, ROUTE_META_GatewayMessage);
    this.batchAsyncMessageHandle = runtime.methodHandle("batchAsyncMessage", RpcGatewayServiceGrpcClient.BatchAsyncMessage, ROUTE_META_BatchGatewayMessage);
    this.disconnectHandle = runtime.methodHandle("disconnect", RpcGatewayServiceGrpcClient.Disconnect, ROUTE_META_GatewayDisconnectRequest);
    this.notifyServerOfflineHandle = runtime.methodHandle("notifyServerOffline", RpcGatewayServiceGrpcClient.NotifyServerOffline, ROUTE_META_ServerOfflineNotice);
  }

  @Override
  public Future<org.playmore.common.transport.proto.EmptyResponse> asyncMessage(org.playmore.common.transport.proto.GatewayMessage request) {
    return runtime.invoke(asyncMessageHandle, request);
  }

  @Override
  public Future<org.playmore.common.transport.proto.EmptyResponse> batchAsyncMessage(org.playmore.common.transport.proto.BatchGatewayMessage request) {
    return runtime.invoke(batchAsyncMessageHandle, request);
  }

  @Override
  public Future<org.playmore.common.transport.proto.GatewayDisconnectResponse> disconnect(org.playmore.common.transport.proto.GatewayDisconnectRequest request) {
    return runtime.invoke(disconnectHandle, request);
  }

  @Override
  public Future<org.playmore.common.transport.proto.EmptyResponse> notifyServerOffline(org.playmore.common.transport.proto.ServerOfflineNotice request) {
    return runtime.invoke(notifyServerOfflineHandle, request);
  }

}
