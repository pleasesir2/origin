// ⚠️ 自动生成代码 — 禁止手动修改！
// 源文件: playmore.rpc
// 生成器: RpcVertxStubGenerator（替代 vertx-grpc protoc 插件，4.5 自持产物）

package org.playmore.common.transport.proto;

import io.vertx.grpc.common.GrpcMessageDecoder;
import io.vertx.grpc.common.GrpcMessageEncoder;
import io.vertx.grpc.common.ServiceMethod;
import io.vertx.grpc.common.ServiceName;

/**
 * <p>Client side ServiceMethod constants of the RpcHotfixService gRPC service.</p>
 * <p>4.5 自持产物：consumer 的 grpc-class 指向本接口，框架只反射读取常量；
 * 常量泛型为 {@code ServiceMethod<Resp, Req>} 翻转形态（与 4.5
 * {@code GrpcClient.request} 的翻转签名配套），业务禁止直接引用。</p>
 */
public interface RpcHotfixServiceGrpcClient {

  /**
   * RpcHotfixService service name.
   */
  ServiceName SERVICE_NAME = ServiceName.create("playmore.transport", "RpcHotfixService");

  /**
   * Compile protobuf RPC client service method.
   */
  ServiceMethod<org.playmore.common.transport.proto.HotfixCompileResponse, org.playmore.common.transport.proto.HotfixCompileRequest> Compile = ServiceMethod.client(
    SERVICE_NAME,
    "Compile",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.HotfixCompileResponse.parser()));

  /**
   * Apply protobuf RPC client service method.
   */
  ServiceMethod<org.playmore.common.transport.proto.HotfixApplyResponse, org.playmore.common.transport.proto.HotfixApplyRequest> Apply = ServiceMethod.client(
    SERVICE_NAME,
    "Apply",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.HotfixApplyResponse.parser()));

  /**
   * Revert protobuf RPC client service method.
   */
  ServiceMethod<org.playmore.common.transport.proto.HotfixApplyResponse, org.playmore.common.transport.proto.HotfixRevertRequest> Revert = ServiceMethod.client(
    SERVICE_NAME,
    "Revert",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.HotfixApplyResponse.parser()));

  /**
   * Query protobuf RPC client service method.
   */
  ServiceMethod<org.playmore.common.transport.proto.HotfixQueryResponse, org.playmore.common.transport.proto.HotfixQueryRequest> Query = ServiceMethod.client(
    SERVICE_NAME,
    "Query",
    GrpcMessageEncoder.encoder(),
    GrpcMessageDecoder.decoder(org.playmore.common.transport.proto.HotfixQueryResponse.parser()));

}
