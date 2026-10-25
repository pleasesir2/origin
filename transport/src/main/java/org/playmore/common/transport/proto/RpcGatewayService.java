// ⚠️ 自动生成代码 — 禁止手动修改！
// 源文件: playmore.rpc
// 生成器: RpcVertxStubGenerator（替代 vertx-grpc protoc 插件，4.5 自持产物）

package org.playmore.common.transport.proto;

import io.vertx.core.Future;

/**
 * <p>Contract definition RpcGatewayService service.</p>
 */
public interface RpcGatewayService {

  Future<org.playmore.common.transport.proto.EmptyResponse> asyncMessage(org.playmore.common.transport.proto.GatewayMessage request);

  Future<org.playmore.common.transport.proto.EmptyResponse> batchAsyncMessage(org.playmore.common.transport.proto.BatchGatewayMessage request);

  Future<org.playmore.common.transport.proto.GatewayDisconnectResponse> disconnect(org.playmore.common.transport.proto.GatewayDisconnectRequest request);

  Future<org.playmore.common.transport.proto.EmptyResponse> notifyServerOffline(org.playmore.common.transport.proto.ServerOfflineNotice request);

}
