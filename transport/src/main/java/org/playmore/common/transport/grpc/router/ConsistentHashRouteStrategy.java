package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.discovery.NodeKey;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;

/** 一致性哈希负载均衡；哈希环只在目录快照更新时重建。 */
public final class ConsistentHashRouteStrategy implements LoadBalancer {
    public static final String NAME = "consistent_hash";
    private static final int VIRTUAL_NODE_COUNT = 160;
    private final AtomicReference<Map<String, NavigableMap<Long, NodeKey>>> rings =
            new AtomicReference<>(Map.of());

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public void onSnapshot(EndpointSnapshot snapshot) {
        HashMap<String, NavigableMap<Long, NodeKey>> next = new HashMap<>();
        snapshot.byGroup().forEach((group, nodes) -> {
            TreeMap<Long, NodeKey> ring = new TreeMap<>();
            for (RouteNode node : nodes) {
                for (int i = 0; i < VIRTUAL_NODE_COUNT; i++) {
                    ring.put(hash(node.nodeKey() + "#" + i), node.nodeKey());
                }
            }
            next.put(group, java.util.Collections.unmodifiableNavigableMap(ring));
        });
        rings.set(Map.copyOf(next));
    }

    @Override
    public RouteNode select(List<RouteNode> candidates, AffinityKey affinity) {
        if (candidates == null || candidates.isEmpty()) {
            return null;
        }
        if (affinity == null) {
            return candidates.get(ThreadLocalRandom.current().nextInt(candidates.size()));
        }
        NavigableMap<Long, NodeKey> ring = rings.get().get(candidates.getFirst().group());
        if (ring != null && !ring.isEmpty()) {
            Map.Entry<Long, NodeKey> entry = ring.ceilingEntry(affinity.hash() & Long.MAX_VALUE);
            NodeKey selected = (entry != null ? entry : ring.firstEntry()).getValue();
            for (RouteNode candidate : candidates) {
                if (candidate.nodeKey().equals(selected)) {
                    return candidate;
                }
            }
        }
        return candidates.get(Math.floorMod(affinity.hash(), candidates.size()));
    }

    private static long hash(String value) {
        return new AffinityKey(value).hash() & Long.MAX_VALUE;
    }

    @Override
    public void close() {
        rings.set(Map.of());
    }
}
