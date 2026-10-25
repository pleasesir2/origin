// ⚠️ 自动生成代码 — 禁止手动修改！
// 源文件: playmore.rpc
// 生成器: RpcVertxStubGenerator（替代 vertx-grpc protoc 插件，4.5 自持产物）

package org.playmore.common.transport.proto;

import io.vertx.core.Future;

/**
 * <p>Contract definition RpcGroovyService service.</p>
 */
public interface RpcGroovyService {

  Future<org.playmore.common.transport.proto.GroovyExecuteResponse> executeGroovy(org.playmore.common.transport.proto.GroovyExecuteRequest request);

}
