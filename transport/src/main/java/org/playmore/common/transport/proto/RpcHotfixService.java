// ⚠️ 自动生成代码 — 禁止手动修改！
// 源文件: playmore.rpc
// 生成器: RpcVertxStubGenerator（替代 vertx-grpc protoc 插件，4.5 自持产物）

package org.playmore.common.transport.proto;

import io.vertx.core.Future;

/**
 * <p>Contract definition RpcHotfixService service.</p>
 */
public interface RpcHotfixService {

  Future<org.playmore.common.transport.proto.HotfixCompileResponse> compile(org.playmore.common.transport.proto.HotfixCompileRequest request);

  Future<org.playmore.common.transport.proto.HotfixApplyResponse> apply(org.playmore.common.transport.proto.HotfixApplyRequest request);

  Future<org.playmore.common.transport.proto.HotfixApplyResponse> revert(org.playmore.common.transport.proto.HotfixRevertRequest request);

  Future<org.playmore.common.transport.proto.HotfixQueryResponse> query(org.playmore.common.transport.proto.HotfixQueryRequest request);

}
