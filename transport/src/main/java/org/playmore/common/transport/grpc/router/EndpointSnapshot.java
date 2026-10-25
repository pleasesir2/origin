package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.discovery.NodeKey;
import org.playmore.common.transport.discovery.ServiceInstance;
import org.playmore.common.transport.discovery.ServiceMetadataKeys;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 原子发布的不可变节点目录快照。 */
public record EndpointSnapshot(Map<NodeKey, RouteNode> byKey,
                               Map<String, List<RouteNode>> byGroup) {
    public static final EndpointSnapshot EMPTY = new EndpointSnapshot(Map.of(), Map.of());

    public EndpointSnapshot {
        byKey = Map.copyOf(byKey);
        LinkedHashMap<String, List<RouteNode>> groups = new LinkedHashMap<>();
        byGroup.forEach((group, nodes) -> groups.put(group, List.copyOf(nodes)));
        byGroup = Map.copyOf(groups);
    }

    public static EndpointSnapshot of(Iterable<RouteNode> nodes) {
        LinkedHashMap<NodeKey, RouteNode> keys = new LinkedHashMap<>();
        LinkedHashMap<String, List<RouteNode>> groups = new LinkedHashMap<>();
        for (RouteNode node : nodes) {
            keys.put(node.nodeKey(), node);
            groups.computeIfAbsent(node.group(), ignored -> new ArrayList<>()).add(node);
        }
        groups.values().forEach(list -> list.sort(Comparator.comparingInt(RouteNode::serverId)));
        return new EndpointSnapshot(keys, groups);
    }

    public RouteNode direct(NodeKey key) {
        return byKey.get(key);
    }

    public List<RouteNode> candidates(String group, String version, Map<String, String> tags) {
        String resolvedGroup = group == null || group.isBlank()
                ? ServiceInstance.DEFAULT_GROUP : group;
        List<RouteNode> nodes = byGroup.getOrDefault(resolvedGroup, List.of());
        boolean filterVersion = version != null && !version.isBlank();
        boolean filterTags = tags != null && !tags.isEmpty();
        if (!filterVersion && !filterTags) {
            return nodes;
        }
        ArrayList<RouteNode> filtered = new ArrayList<>(nodes.size());
        for (RouteNode node : nodes) {
            if (filterVersion && !version.equals(node.metadata().get(ServiceMetadataKeys.VERSION))) {
                continue;
            }
            if (filterTags && !tagsMatch(node.metadata(), tags)) {
                continue;
            }
            filtered.add(node);
        }
        return List.copyOf(filtered);
    }

    private static boolean tagsMatch(Map<String, String> metadata, Map<String, String> tags) {
        for (Map.Entry<String, String> tag : tags.entrySet()) {
            if (!tag.getValue().equals(metadata.get(ServiceMetadataKeys.tag(tag.getKey())))) {
                return false;
            }
        }
        return true;
    }
}
