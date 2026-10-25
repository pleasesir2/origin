package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.grpc.cluster.ClusterStrategy;

/**
 * 单次 RPC 调用解析后的不可变执行计划。
 * <p>
 * 组成（doc/refactor/55 §4.4）：
 * <ul>
 *   <li>{@code route} —— 路由计划，依赖实时 endpoint 状态 / 定向 serverId / 负载均衡，
 *       <b>每次调用</b>重新解析；</li>
 *   <li>{@code governance} —— 6 项治理参数的不可变快照，按配置版本缓存于
 *       {@link org.playmore.common.transport.grpc.proxy.RpcMethodHandle}，版本不变时<b>直接复用</b>。</li>
 * </ul>
 * 下方 {@code cluster()} 等便捷访问器委托到 {@code governance}，
 * 供 {@code ClusterInvoker} / {@code RpcCallRuntime} 以原调用面读写。
 *
 * @author playmore
 */
public record InvocationPlan(String interfaceName, String methodName, InvocationRoute route,
                             MethodGovernance governance) {
    public InvocationPlan {
        if (interfaceName == null || interfaceName.isBlank()
                || methodName == null || methodName.isBlank()
                || route == null || governance == null) {
            throw new IllegalArgumentException("InvocationPlan 必填字段不能为空");
        }
    }

    public ClusterStrategy cluster() {
        return governance.cluster();
    }

    public long timeoutMillis() {
        return governance.timeoutMillis();
    }

    public int retries() {
        return governance.retries();
    }

    public boolean idempotent() {
        return governance.idempotent();
    }

    public long failbackRetryIntervalMillis() {
        return governance.failbackRetryIntervalMillis();
    }

    public int failbackMaxRetries() {
        return governance.failbackMaxRetries();
    }
}
