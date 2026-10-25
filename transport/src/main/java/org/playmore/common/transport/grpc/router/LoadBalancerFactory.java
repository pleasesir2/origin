package org.playmore.common.transport.grpc.router;

/** 严格负载均衡工厂。 */
public final class LoadBalancerFactory {
    private LoadBalancerFactory() {
    }

    public static LoadBalancer create(String name) {
        String resolved = name == null || name.isBlank() ? RoundRobinRouteStrategy.NAME : name.trim().toLowerCase();
        return switch (resolved) {
            case RoundRobinRouteStrategy.NAME -> new RoundRobinRouteStrategy();
            case LeastActiveRouteStrategy.NAME -> new LeastActiveRouteStrategy();
            case ConsistentHashRouteStrategy.NAME -> new ConsistentHashRouteStrategy();
            default -> throw new IllegalArgumentException("不支持的 load-balance: " + name
                    + "，合法值: round_robin, least_active, consistent_hash");
        };
    }
}
