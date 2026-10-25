package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.discovery.NodeKey;

import java.util.Objects;

/**
 * 路由选择结果 —— 选中的节点唯一标识。
 * <p>
 * 调用方按 {@code ServiceRouter#addressOf(NodeKey)} 解析地址后由原生 Vert.x
 * {@code GrpcClient} 发起请求；不再携带 grpc-java {@code Channel}
 * （该字段随 grpc-java 旧路径退役）。
 *
 * @param nodeKey 选中的节点唯一标识
 */
public record RouteTarget(NodeKey nodeKey) {

    public RouteTarget {
        Objects.requireNonNull(nodeKey, "nodeKey");
    }
}
