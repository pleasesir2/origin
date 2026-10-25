// ⚠️ 自动生成代码 — 禁止手动修改！
// 源文件: playmore.rpc
// 生成器: RpcVertxStubGenerator（替代 vertx-grpc protoc 插件，4.5 自持产物）

package org.playmore.common.transport.proto;

import io.vertx.grpc.common.GrpcMessageDecoder;
import io.vertx.grpc.common.GrpcMessageEncoder;
import io.vertx.grpc.common.ServiceMethod;
import io.vertx.grpc.common.ServiceName;

/**
 * <p>Client side ServiceMethod constants of the RpcGatewayService gRPC service.</p>
 * <p>4.5 自持产物：consumer 的 grpc-class 指向本接口，框架只反射读取常量；
 * 常量泛型为 {@code ServiceMethod<Resp, Req>} 翻转形态（与 4.5
 * {@code GrpcClient.request} 的翻转签名配套），业务禁止直接引用。</p>
 */
public interface RpcGatewayServiceGrpcClient {

  /**
   * RpcGatewayService service name.
   */
  ServiceName SERVICE_NAME = ServiceName.create("playmore.transport", "RpcGatewayService");

  /**
   * AsyncMessage protobuf RPC client service method.
   */
  ServiceMethod<org.playmore.common.transport.proto.EmptyResponse, org.playmore.common.transport.proto.GatewayMessage> AsyncMessage = ServiceMethod.client(
    SERVICE_NAME,
    "AsyncMessage",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.EmptyResponse.parser()));

  /**
   * BatchAsyncMessage protobuf RPC client service method.
   */
  ServiceMethod<org.playmore.common.transport.proto.EmptyResponse, org.playmore.common.transport.proto.BatchGatewayMessage> BatchAsyncMessage = ServiceMethod.client(
    SERVICE_NAME,
    "BatchAsyncMessage",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.EmptyResponse.parser()));

  /**
   * Disconnect protobuf RPC client service method.
   */
  ServiceMethod<org.playmore.common.transport.proto.GatewayDisconnectResponse, org.playmore.common.transport.proto.GatewayDisconnectRequest> Disconnect = ServiceMethod.client(
    SERVICE_NAME,
    "Disconnect",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.GatewayDisconnectResponse.parser()));

  /**
   * NotifyServerOffline protobuf RPC client service method.
   */
  ServiceMethod<org.playmore.common.transport.proto.EmptyResponse, org.playmore.common.transport.proto.ServerOfflineNotice> NotifyServerOffline = ServiceMethod.client(
    SERVICE_NAME,
    "NotifyServerOffline",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.EmptyResponse.parser()));

}
