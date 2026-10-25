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
 * <p>Static client proxy for the RpcHotfixService gRPC service (replaces the retired JDK dynamic proxy).</p>
 * <p>方法体只做类型化胶水：每方法一个 {@link RpcMethodHandle}（方法身份 +
 * 治理快照缓存槽，doc/refactor/55 §7）直传 {@link RpcCallRuntime}；
 * 业务 {@code @Inject} 注入 {@code RpcHotfixServiceClient} 契约接口，运行时实为本类实例。</p>
 */
public final class RpcHotfixServiceClientProxy implements RpcHotfixServiceClient {

  private final RpcCallRuntime runtime;

  private final RpcMethodHandle compileHandle;
  private final RpcMethodHandle applyHandle;
  private final RpcMethodHandle revertHandle;
  private final RpcMethodHandle queryHandle;

  private static final Descriptors.FieldDescriptor ROUTE_META_HotfixCompileRequest =
      org.playmore.common.transport.proto.HotfixCompileRequest.getDescriptor().findFieldByName("route_meta");

  private static final Descriptors.FieldDescriptor ROUTE_META_HotfixApplyRequest =
      org.playmore.common.transport.proto.HotfixApplyRequest.getDescriptor().findFieldByName("route_meta");

  private static final Descriptors.FieldDescriptor ROUTE_META_HotfixRevertRequest =
      org.playmore.common.transport.proto.HotfixRevertRequest.getDescriptor().findFieldByName("route_meta");

  private static final Descriptors.FieldDescriptor ROUTE_META_HotfixQueryRequest =
      org.playmore.common.transport.proto.HotfixQueryRequest.getDescriptor().findFieldByName("route_meta");

  public RpcHotfixServiceClientProxy(Supplier<ServiceRouter> routerSupplier) {
    this.runtime = new RpcCallRuntime("RpcHotfixService", routerSupplier);
    this.compileHandle = runtime.methodHandle("compile", RpcHotfixServiceGrpcClient.Compile, ROUTE_META_HotfixCompileRequest);
    this.applyHandle = runtime.methodHandle("apply", RpcHotfixServiceGrpcClient.Apply, ROUTE_META_HotfixApplyRequest);
    this.revertHandle = runtime.methodHandle("revert", RpcHotfixServiceGrpcClient.Revert, ROUTE_META_HotfixRevertRequest);
    this.queryHandle = runtime.methodHandle("query", RpcHotfixServiceGrpcClient.Query, ROUTE_META_HotfixQueryRequest);
  }

  @Override
  public Future<org.playmore.common.transport.proto.HotfixCompileResponse> compile(org.playmore.common.transport.proto.HotfixCompileRequest request) {
    return runtime.invoke(compileHandle, request);
  }

  @Override
  public Future<org.playmore.common.transport.proto.HotfixApplyResponse> apply(org.playmore.common.transport.proto.HotfixApplyRequest request) {
    return runtime.invoke(applyHandle, request);
  }

  @Override
  public Future<org.playmore.common.transport.proto.HotfixApplyResponse> revert(org.playmore.common.transport.proto.HotfixRevertRequest request) {
    return runtime.invoke(revertHandle, request);
  }

  @Override
  public Future<org.playmore.common.transport.proto.HotfixQueryResponse> query(org.playmore.common.transport.proto.HotfixQueryRequest request) {
    return runtime.invoke(queryHandle, request);
  }

}
