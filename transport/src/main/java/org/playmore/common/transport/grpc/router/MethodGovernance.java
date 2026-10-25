package org.playmore.common.transport.grpc.router;

import org.playmore.common.transport.grpc.cluster.ClusterStrategy;

/**
 * 方法级治理参数快照（doc/refactor/55 §4.1）。
 * <p>
 * 6 项治理参数（cluster / timeout / retries / idempotent / failback*）在<b>同一次配置读取</b>上
 * 一次性解析完毕并冻结为不可变对象，由 {@link org.playmore.common.transport.grpc.proxy.RpcMethodHandle} 按
 * {@code (interfaceName, methodName, configVersion)} 缓存，稳态热路径零 Map 查找、零解析。
 * <p>
 * 约束：
 * <ul>
 *   <li>不持有 {@code Config}、{@code JsonObject}、Map 等可变配置对象 —— 默认值、
 *       接口级覆盖、方法级覆盖在构造前已全部归一完毕；</li>
 *   <li>一个实例必须来自同一次配置快照，禁止分 6 次读取动态配置后拼装
 *       （会产生版本撕裂，见 doc/55 §12.3）。</li>
 * </ul>
 *
 * @author playmore
 */
public record MethodGovernance(
        ClusterStrategy cluster,
        long timeoutMillis,
        int retries,
        boolean idempotent,
        long failbackRetryIntervalMillis,
        int failbackMaxRetries) {

    public MethodGovernance {
        if (cluster == null) {
            throw new IllegalArgumentException("MethodGovernance.cluster 不能为空");
        }
        if (timeoutMillis < 0 || retries < 0
                || failbackRetryIntervalMillis < 0 || failbackMaxRetries < 0) {
            throw new IllegalArgumentException("MethodGovernance 数值配置不能为负数");
        }
    }
}
