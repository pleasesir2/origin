package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.discovery.NodeKey;

import java.util.Set;

/**
 * 四元组解析后没有可调用节点。
 */
public final class NoAvailableNodeException extends RuntimeException {

    private final String interfaceName;
    private final InvocationRoute routePlan;
    private final Set<NodeKey> excludedNodes;

    public NoAvailableNodeException(String interfaceName, InvocationRoute routePlan, Set<NodeKey> excludedNodes) {
        super("无可用 RPC 节点: interface=" + interfaceName
                + ", serverType=" + routePlan.serverType()
                + ", group=" + routePlan.group()
                + ", mode=" + routePlan.mode()
                + ", targetServerId=" + routePlan.targetServerId()
                + ", version=" + routePlan.version()
                + ", tags=" + routePlan.tags()
                + ", hashKey=" + routePlan.hashKey()
                + ", excluded=" + excludedNodes);
        this.interfaceName = interfaceName;
        this.routePlan = routePlan;
        this.excludedNodes = Set.copyOf(excludedNodes);
    }

    public String interfaceName() {
        return interfaceName;
    }

    public InvocationRoute routePlan() {
        return routePlan;
    }

    public Set<NodeKey> excludedNodes() {
        return excludedNodes;
    }
}
