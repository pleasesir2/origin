package org.playmore.common.transport.grpc.router;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** 纯轮询负载均衡。 */
public final class RoundRobinRouteStrategy implements LoadBalancer {
    public static final String NAME = "round_robin";
    private final ConcurrentHashMap<String, AtomicInteger> counters = new ConcurrentHashMap<>();

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public RouteNode select(List<RouteNode> candidates, AffinityKey affinity) {
        if (candidates == null || candidates.isEmpty()) {
            return null;
        }
        String group = candidates.getFirst().group();
        int index = counters.computeIfAbsent(group, ignored -> new AtomicInteger())
                .getAndIncrement() & Integer.MAX_VALUE;
        return candidates.get(index % candidates.size());
    }

    @Override
    public void close() {
        counters.clear();
    }
}
