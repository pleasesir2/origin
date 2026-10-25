package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.discovery.NodeKey;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/** 纯最少活跃负载均衡。 */
public final class LeastActiveRouteStrategy implements LoadBalancer {
    public static final String NAME = "least_active";
    private final ConcurrentHashMap<NodeKey, AtomicInteger> activeCounts = new ConcurrentHashMap<>();

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public RouteNode select(List<RouteNode> candidates, AffinityKey affinity) {
        if (candidates == null || candidates.isEmpty()) {
            return null;
        }
        int least = Integer.MAX_VALUE;
        ArrayList<RouteNode> selected = new ArrayList<>(candidates.size());
        for (RouteNode node : candidates) {
            int active = activeCount(node.nodeKey());
            if (active < least) {
                least = active;
                selected.clear();
                selected.add(node);
            } else if (active == least) {
                selected.add(node);
            }
        }
        return selected.size() == 1 ? selected.getFirst()
                : selected.get(ThreadLocalRandom.current().nextInt(selected.size()));
    }

    @Override
    public void onCallStart(NodeKey nodeKey) {
        activeCounts.computeIfAbsent(nodeKey, ignored -> new AtomicInteger()).incrementAndGet();
    }

    @Override
    public void onCallEnd(NodeKey nodeKey) {
        AtomicInteger count = activeCounts.get(nodeKey);
        if (count != null && count.decrementAndGet() <= 0) {
            activeCounts.remove(nodeKey, count);
        }
    }

    public int getActiveCount(NodeKey nodeKey) {
        return activeCount(nodeKey);
    }

    private int activeCount(NodeKey nodeKey) {
        AtomicInteger count = activeCounts.get(nodeKey);
        return count == null ? 0 : count.get();
    }

    @Override
    public void close() {
        activeCounts.clear();
    }
}
