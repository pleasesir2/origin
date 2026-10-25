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
 * <p>Static client proxy for the RpcChatService gRPC service (replaces the retired JDK dynamic proxy).</p>
 * <p>方法体只做类型化胶水：每方法一个 {@link RpcMethodHandle}（方法身份 +
 * 治理快照缓存槽，doc/refactor/55 §7）直传 {@link RpcCallRuntime}；
 * 业务 {@code @Inject} 注入 {@code RpcChatServiceClient} 契约接口，运行时实为本类实例。</p>
 */
public final class RpcChatServiceClientProxy implements RpcChatServiceClient {

  private final RpcCallRuntime runtime;

  private final RpcMethodHandle castHandle;
  private final RpcMethodHandle callHandle;

  private static final Descriptors.FieldDescriptor ROUTE_META_RpcRequest =
      org.playmore.common.transport.proto.RpcRequest.getDescriptor().findFieldByName("route_meta");

  public RpcChatServiceClientProxy(Supplier<ServiceRouter> routerSupplier) {
    this.runtime = new RpcCallRuntime("RpcChatService", routerSupplier);
    this.castHandle = runtime.methodHandle("cast", RpcChatServiceGrpcClient.Cast, ROUTE_META_RpcRequest);
    this.callHandle = runtime.methodHandle("call", RpcChatServiceGrpcClient.Call, ROUTE_META_RpcRequest);
  }

  @Override
  public Future<org.playmore.common.transport.proto.EmptyResponse> cast(org.playmore.common.transport.proto.RpcRequest request) {
    return runtime.invoke(castHandle, request);
  }

  @Override
  public Future<org.playmore.common.transport.proto.RpcResponse> call(org.playmore.common.transport.proto.RpcRequest request) {
    return runtime.invoke(callHandle, request);
  }

}
