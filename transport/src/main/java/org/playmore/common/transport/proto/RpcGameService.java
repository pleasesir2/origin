// ⚠️ 自动生成代码 — 禁止手动修改！
// 源文件: playmore.rpc
// 生成器: RpcVertxStubGenerator（替代 vertx-grpc protoc 插件，4.5 自持产物）

package org.playmore.common.transport.proto;

import io.vertx.core.Future;

/**
 * <p>Contract definition RpcGameService service.</p>
 */
public interface RpcGameService {

  Future<org.playmore.common.transport.proto.EmptyResponse> cast(org.playmore.common.transport.proto.RpcRequest request);

  Future<org.playmore.common.transport.proto.RpcResponse> call(org.playmore.common.transport.proto.RpcRequest request);

  Future<org.playmore.common.transport.proto.EmptyResponse> broadcast(org.playmore.common.transport.proto.RpcRequest request);

}
