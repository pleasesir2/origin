package org.playmore.common.transport.grpc.router;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import com.typesafe.config.Config;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.grpc.cluster.ClusterStrategy;
import org.playmore.common.transport.proto.ServerType;

import java.util.*;

/**
 * 传输层 Consumer 配置加载器（对标 Dubbo {@code @DubboReference} / {@code ReferenceConfig}）
 * <p>
 * 支持<b>方法级治理配置</b>覆盖（对标 Dubbo {@code @Method}），优先级：
 * <pre>
 *   方法级 methods.{methodName}.timeout  &gt;  接口级 timeout  &gt;  全局默认
 * </pre>
 * <p>
 * 配置示例：
 * <pre>
 * # gateway/transport-generated.conf（生成物，来自 playmore.rpc 的 consumer 块）
 * transport {
 *   consumers {
 *     RpcGameService {
 *       grpc-class   = "org.playmore.common.transport.proto.RpcGameServiceGrpcClient"
 *       providers    = ["game"]
 *       group        = "default"
 *       load-balance = "round_robin"
 *       cluster      = "failfast"          # 接口级默认
 *       timeout      = 5000                # 接口级默认
 *       retries      = 2                   # 接口级默认
 *     }
 *   }
 * }
 *
 * # gateway/transport.conf（人工，HOCON 对象深合并，只写需要覆盖的字段）
 * transport {
 *   consumers {
 *     RpcGameService {
 *       methods {
 *         cast      { timeout = 1000, cluster = "failfast" }
 *         broadcast { cluster = "failsafe" }
 *       }
 *     }
 *   }
 * }
 * </pre>
 * <p>
 * <b>为何用对象而非数组</b>：HOCON 数组不能按元素合并 —— 人工文件里写 {@code consumers = [...]}
 * 会整段覆盖生成物，方法级治理就无法叠加在生成的接口级默认值之上。对象形态下二者天然深合并。
 *
 * @author zhangpeng
 */
public final class TransportConsumerConfig {

    private static final Logger log = LogManager.getLogger(TransportConsumerConfig.class);


    private static final String CONSUMERS_PATH = "transport.consumers";

    private TransportConsumerConfig() {
    }

    /**
     * 方法级治理配置（不可变，对标 Dubbo {@code @Method}）
     * <p>
     * 字段值为 null 表示"未配置"，此时使用接口级默认值。
     *
     * @param timeout 方法超时（毫秒），null 表示使用接口级
     * @param cluster 方法容错策略，null 表示使用接口级
     * @param retries 方法重试次数，null 表示使用接口级
     */
    public record MethodConfig(Long timeout, ClusterStrategy cluster, Integer retries, Boolean idempotent) {
        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder("{");
            if (timeout != null) {
                sb.append("timeout=").append(timeout).append("ms");
            }
            if (cluster != null) {
                if (sb.length() > 1) {
                    sb.append(", ");
                }
                sb.append("cluster=").append(cluster.getValue());
            }
            if (retries != null) {
                if (sb.length() > 1) {
                    sb.append(", ");
                }
                sb.append("retries=").append(retries);
            }
            if (idempotent != null) {
                if (sb.length() > 1) {
                    sb.append(", ");
                }
                sb.append("idempotent=").append(idempotent);
            }
            return sb.append("}").toString();
        }
    }

    /**
     * Consumer 配置项（不可变数据类，对标 Dubbo ReferenceConfig）
     * <p>
     * <b>接口 1:N</b>：一个接口通过 `providers` 列表声明 Provider serverType，
     * 单类型接口也必须使用单元素列表。
     * 负载均衡绝不跨 serverType 混合节点（路由策略按 interface@serverType 隔离）。
     *
     * @param grpcClassName         ServiceMethod 常量载体类全限定名（官方生成的 {@code *GrpcClient}）
     * @param name                  接口名（= playmore.rpc 的 service 名，同时即路由 interfaceName）
     * @param providers             Provider 所属 serverType 列表（至少 1 个，不可变）
     * @param group                 服务分组（对标 Dubbo group，用于环境隔离/灰度发布，默认 "default"）
     * @param strategy              路由策略名称
     * @param cluster               接口级集群容错策略
     * @param timeout               接口级调用超时（毫秒），0 表示不限制
     * @param retries               接口级重试次数
     * @param failbackRetryInterval failback 重试间隔（毫秒）
     * @param failbackMaxRetries    failback 最大重试次数
     * @param methods               方法级配置覆盖（methodName → MethodConfig），不可变
     */
    public record ConsumerEntry(String grpcClassName, String name, List<ServerType> providers, String group,
                                String loadBalance,
                                ClusterStrategy cluster, long timeout, int retries, boolean idempotent,
                                long failbackRetryInterval, int failbackMaxRetries,
                                Map<String, MethodConfig> methods) {

        /**
         * 解析方法级超时（优先方法级 → 接口级 → 0）
         */
        public long resolveTimeout(String methodName) {
            MethodConfig mc = methods.get(methodName);
            if (mc != null && mc.timeout() != null) {
                return mc.timeout();
            }
            return timeout;
        }

        /**
         * 解析方法级集群容错策略（优先方法级 → 接口级）
         */
        public ClusterStrategy resolveCluster(String methodName) {
            MethodConfig mc = methods.get(methodName);
            if (mc != null && mc.cluster() != null) {
                return mc.cluster();
            }
            return cluster;
        }

        /**
         * 解析方法级重试次数（优先方法级 → 接口级）
         */
        public int resolveRetries(String methodName) {
            MethodConfig mc = methods.get(methodName);
            if (mc != null && mc.retries() != null) {
                return mc.retries();
            }
            return retries;
        }

        public boolean resolveIdempotent(String methodName) {
            MethodConfig mc = methods.get(methodName);
            return mc != null && mc.idempotent() != null ? mc.idempotent() : idempotent;
        }

        @Override
        public String toString() {
            String base = grpcClassName + " → " + name + " [providers=" + providers
                    + ", group=" + group
                    + ", loadBalance=" + loadBalance
                    + ", cluster=" + cluster.getValue() + ", timeout=" + timeout + "ms"
                    + ", retries=" + retries + ", idempotent=" + idempotent + "]";
            if (!methods.isEmpty()) {
                base += " methods=" + methods;
            }
            return base;
        }
    }

    /**
     * 从当前模块的 application.conf 加载 Consumer 配置
     * <p>
     * 读取 {@code transport.consumers} 对象：key = 目标 service 名，value = 治理配置。
     * key 按字典序遍历，保证代理创建顺序与日志输出稳定可比对。
     *
     * @return Consumer 配置列表（不可变）
     */
    public static List<ConsumerEntry> load() {
        if (!AppConfig.hasPath(CONSUMERS_PATH)) {
            log.info("未找到 Consumer 配置: {}", CONSUMERS_PATH);
            return Collections.emptyList();
        }

        Config consumersCfg = AppConfig.getSubConfig(CONSUMERS_PATH);
        List<String> names = new ArrayList<>(consumersCfg.root().keySet());
        Collections.sort(names);

        List<ConsumerEntry> entries = new ArrayList<>(names.size());
        for (String name : names) {
            Config cfg = consumersCfg.getConfig(name);
            String grpcClassName = cfg.getString("grpc-class");
            String grpcSimpleName = grpcClassName.substring(grpcClassName.lastIndexOf('.') + 1);
            if (!grpcSimpleName.endsWith("GrpcClient")) {
                throw new IllegalArgumentException("grpc-class 必须是官方生成的 *GrpcClient 常量载体: " + grpcClassName);
            }
            // 配置 key 必须等于 grpc-class 去掉 GrpcClient 后缀（生成物天然满足；
            // 人工覆盖时若写错 key，会静默新增一个 consumer 而非覆盖 —— 这里 fail-fast）
            String derived = grpcSimpleName.substring(0, grpcSimpleName.length() - "GrpcClient".length());
            if (!derived.equals(name)) {
                throw new IllegalArgumentException("Consumer 配置错误: key 必须与 grpc-class 的 service 名一致, key="
                        + name + ", grpc-class=" + grpcClassName + "（期望 key=" + derived + "）");
            }
            // 字符串配置在加载时解析为 ServerType 枚举（fail-fast，启动期暴露拼写错误）
            List<String> providerNames = List.copyOf(cfg.getStringList("providers"));
            if (providerNames.isEmpty()) {
                throw new IllegalArgumentException("Consumer 配置错误: providers 不能为空, name=" + name);
            }
            List<ServerType> providers = providerNames.stream()
                    .map(org.playmore.common.transport.discovery.ServerTypes::fromConfig)
                    .toList();
            String group = cfg.hasPath("group") ? cfg.getString("group")
                    : org.playmore.common.transport.discovery.ServiceInstance.DEFAULT_GROUP;
            String loadBalance = cfg.hasPath("load-balance")
                    ? cfg.getString("load-balance") : RoundRobinRouteStrategy.NAME;
            ClusterStrategy cluster = cfg.hasPath("cluster")
                    ? ClusterStrategy.parse(cfg.getString("cluster")) : ClusterStrategy.FAILFAST;
            long timeout = cfg.hasPath("timeout") ? cfg.getLong("timeout") : 0;
            int retries = cfg.hasPath("retries") ? cfg.getInt("retries") : 2;
            boolean idempotent = cfg.hasPath("idempotent") && cfg.getBoolean("idempotent");
            long failbackRetryInterval = cfg.hasPath("failback-retry-interval")
                    ? cfg.getLong("failback-retry-interval") : 5000;
            int failbackMaxRetries = cfg.hasPath("failback-max-retries")
                    ? cfg.getInt("failback-max-retries") : 3;

            // 解析方法级配置
            Map<String, MethodConfig> methods = parseMethodConfigs(cfg);

            entries.add(new ConsumerEntry(grpcClassName, name, providers, group, loadBalance, cluster,
                    timeout, retries, idempotent, failbackRetryInterval, failbackMaxRetries, methods));
        }

        String serverType = AppConfig.getString("transport.server-type", "unknown");
        log.info("加载 Consumer 配置完成, serverType={}, 接口数={}, 详情: {}", serverType, entries.size(), entries);

        return Collections.unmodifiableList(entries);
    }

    /**
     * 解析方法级配置（methods 段）
     * <p>
     * 配置格式：
     * <pre>
     * methods {
     *   cast      { timeout = 1000, cluster = "failfast" }
     *   broadcast { cluster = "failsafe" }
     * }
     * </pre>
     */
    private static Map<String, MethodConfig> parseMethodConfigs(Config cfg) {
        if (!cfg.hasPath("methods")) {
            return Collections.emptyMap();
        }

        Config methodsCfg = cfg.getConfig("methods");
        Map<String, MethodConfig> result = new HashMap<>();

        for (Map.Entry<String, com.typesafe.config.ConfigValue> entry : methodsCfg.root().entrySet()) {
            String methodName = entry.getKey();
            Config methodCfg = methodsCfg.getConfig(methodName);

            Long methodTimeout = methodCfg.hasPath("timeout") ? methodCfg.getLong("timeout") : null;
            ClusterStrategy methodCluster = methodCfg.hasPath("cluster")
                    ? ClusterStrategy.parse(methodCfg.getString("cluster")) : null;
            Integer methodRetries = methodCfg.hasPath("retries") ? methodCfg.getInt("retries") : null;
            Boolean methodIdempotent = methodCfg.hasPath("idempotent")
                    ? methodCfg.getBoolean("idempotent") : null;

            result.put(methodName, new MethodConfig(methodTimeout, methodCluster,
                    methodRetries, methodIdempotent));
        }

        return Collections.unmodifiableMap(result);
    }
}
