package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.discovery.NodeKey;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/** 服务节点目录；写时重建快照，调用热路径只读取一次原子引用。 */
public final class ServiceDirectory {
    private final ConcurrentHashMap<NodeKey, RouteNode> nodes = new ConcurrentHashMap<>();
    private final AtomicReference<EndpointSnapshot> snapshot =
            new AtomicReference<>(EndpointSnapshot.EMPTY);

    public EndpointSnapshot snapshot() {
        return snapshot.get();
    }

    public synchronized EndpointSnapshot upsert(RouteNode node) {
        nodes.put(node.nodeKey(), node);
        return rebuild();
    }

    public synchronized EndpointSnapshot remove(NodeKey nodeKey) {
        nodes.remove(nodeKey);
        return rebuild();
    }

    public synchronized void clear() {
        nodes.clear();
        snapshot.set(EndpointSnapshot.EMPTY);
    }

    private EndpointSnapshot rebuild() {
        EndpointSnapshot next = EndpointSnapshot.of(nodes.values());
        snapshot.set(next);
        return next;
    }
}
