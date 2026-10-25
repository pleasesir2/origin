package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.discovery.NodeKey;

import java.util.Map;
import java.util.Objects;

/**
 * 路由节点不可变载体。
 * <p>
 * 原生 Vert.x {@code GrpcClient} 按 {@code SocketAddress} 直连，连接复用由客户端内部管理，
 * 节点载体不再携带 grpc-java {@code Channel}（该字段随 grpc-java 旧路径退役）。
 *
 * @param nodeKey  节点唯一标识
 * @param metadata 节点扩展元数据（version / weight / tags 等）
 */
public record RouteNode(NodeKey nodeKey, Map<String, String> metadata) {

    public RouteNode {
        Objects.requireNonNull(nodeKey, "nodeKey");
        metadata = (metadata == null || metadata.isEmpty()) ? Map.of() : Map.copyOf(metadata);
    }

    public int serverId() {
        return nodeKey.serverId();
    }

    public String group() {
        return nodeKey.group();
    }
}
