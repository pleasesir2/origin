package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.discovery.NodeKey;

import java.util.List;

/** 纯负载均衡接口：不保存节点、不执行过滤、不执行网络调用。 */
public interface LoadBalancer {
    String name();

    RouteNode select(List<RouteNode> candidates, AffinityKey affinity);

    default void onSnapshot(EndpointSnapshot snapshot) {
    }

    default void onCallStart(NodeKey nodeKey) {
    }

    default void onCallEnd(NodeKey nodeKey) {
    }

    default void close() {
    }
}
