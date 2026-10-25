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
 * <p>Static client proxy for the RpcGroovyService gRPC service (replaces the retired JDK dynamic proxy).</p>
 * <p>方法体只做类型化胶水：每方法一个 {@link RpcMethodHandle}（方法身份 +
 * 治理快照缓存槽，doc/refactor/55 §7）直传 {@link RpcCallRuntime}；
 * 业务 {@code @Inject} 注入 {@code RpcGroovyServiceClient} 契约接口，运行时实为本类实例。</p>
 */
public final class RpcGroovyServiceClientProxy implements RpcGroovyServiceClient {

  private final RpcCallRuntime runtime;

  private final RpcMethodHandle executeGroovyHandle;

  private static final Descriptors.FieldDescriptor ROUTE_META_GroovyExecuteRequest =
      org.playmore.common.transport.proto.GroovyExecuteRequest.getDescriptor().findFieldByName("route_meta");

  public RpcGroovyServiceClientProxy(Supplier<ServiceRouter> routerSupplier) {
    this.runtime = new RpcCallRuntime("RpcGroovyService", routerSupplier);
    this.executeGroovyHandle = runtime.methodHandle("executeGroovy", RpcGroovyServiceGrpcClient.ExecuteGroovy, ROUTE_META_GroovyExecuteRequest);
  }

  @Override
  public Future<org.playmore.common.transport.proto.GroovyExecuteResponse> executeGroovy(org.playmore.common.transport.proto.GroovyExecuteRequest request) {
    return runtime.invoke(executeGroovyHandle, request);
  }

}
