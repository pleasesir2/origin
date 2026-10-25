package org.playmore.common.transport.grpc.config;

import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Client;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.kv.GetResponse;
import io.etcd.jetcd.options.GetOption;
import io.etcd.jetcd.options.WatchOption;
import io.etcd.jetcd.watch.WatchEvent;
import io.etcd.jetcd.watch.WatchResponse;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.transport.grpc.cluster.ClusterStrategy;
import org.playmore.common.transport.grpc.router.TransportConsumerConfig.MethodConfig;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * etcd 配置热更新监听器
 * <p>
 * 利用 etcd Watch 机制实现运行时动态更新 RPC 治理配置（超时、重试、容错策略等），
 * 无需重启服务。
 * <p>
 * <b>设计理念</b>：
 * <ul>
 *   <li>复用已有 etcd 基础设施，零额外依赖（不需要 Nacos/Apollo 等配置中心）</li>
 *   <li>Watch 机制毫秒级生效</li>
 *   <li>配置变更有版本历史（etcd revision）</li>
 *   <li>只更新治理参数（timeout/cluster/retries），不影响路由策略和连接</li>
 * </ul>
 * <p>
 * <b>etcd Key 格式</b>：
 * <pre>
 * /namespace/config/transport/{interfaceName}
 * </pre>
 * <p>
 * <b>etcd Value 格式</b>（JSON）：
 * <pre>
 * {
 *   "timeout": 3000,
 *   "cluster": "failover",
 *   "retries": 5,
 *   "methods": {
 *     "cast": {"timeout": 1000, "cluster": "failfast"},
 *     "call": {"timeout": 5000, "retries": 3}
 *   }
 * }
 * </pre>
 * <p>
 * <b>配置优先级</b>：etcd 动态配置 > application.conf 静态配置 > 全局默认
 * <p>
 * <b>使用方式</b>：
 * <pre>
 * // 通过 etcdctl 写入配置
 * etcdctl put /playmore/config/transport/RpcGameService \
 *   '{"timeout":3000,"cluster":"failover","retries":5}'
 *
 * // 删除配置（回退到 application.conf 静态配置）
 * etcdctl del /playmore/config/transport/RpcGameService
 * </pre>
 *
 * @author zhangpeng
 */
public class EtcdConfigWatcher {

    private static final Logger log = LogManager.getLogger(EtcdConfigWatcher.class);


    private final Client etcdClient;
    private final String namespace;
    private Watch.Watcher watcher;

    /**
     * 配置变更回调
     */
    private final ConfigChangeCallback callback;

    /**
     * 是否已关闭（防止关闭后仍触发重连）
     */
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * Watch 重连最大尝试次数
     */
    private static final int MAX_WATCH_RECONNECT_ATTEMPTS = 10;

    /**
     * 当前动态配置缓存：interfaceName → 动态覆盖的 ConsumerEntry
     */
    private final ConcurrentHashMap<String, ConfigOverride> dynamicConfigs = new ConcurrentHashMap<>();

    /**
     * 每接口已应用的 etcd revision（doc/refactor/55 §5.4/§18.3）：
     * 乱序 / 重连回放的旧事件（revision ≤ 已应用值）直接丢弃，
     * 防止旧配置覆盖新配置。
     */
    private final ConcurrentHashMap<String, Long> appliedRevisions = new ConcurrentHashMap<>();

    public EtcdConfigWatcher(Client etcdClient, String namespace, ConfigChangeCallback callback) {
        this.etcdClient = etcdClient;
        this.namespace = namespace;
        this.callback = callback;
    }

    /**
     * 启动配置监听
     * <p>
     * 先拉取全量配置，再 Watch 增量变更。
     */
    public void start() {
        if (closed.get()) {
            log.info("etcd ConfigWatcher 已关闭, 跳过 start()");
            return;
        }

        String prefix = namespace + "/config/transport/";
        ByteSequence prefixKey = ByteSequence.from(prefix, StandardCharsets.UTF_8);

        // Step 1: 拉取全量
        try {
            GetResponse response = etcdClient.getKVClient().get(
                    prefixKey,
                    GetOption.builder().isPrefix(true).build()
            ).get(5, TimeUnit.SECONDS);

            for (var kv : response.getKvs()) {
                String key = kv.getKey().toString(StandardCharsets.UTF_8);
                String value = kv.getValue().toString(StandardCharsets.UTF_8);
                String interfaceName = extractInterfaceName(key, prefix);
                if (interfaceName != null) {
                    applyConfig(interfaceName, value, kv.getModRevision());
                }
            }
            log.info("etcd 配置热更新: 全量拉取完成, 动态配置数={}", dynamicConfigs.size());
        } catch (Exception e) {
            // 关闭态或 etcd client/channel 已关闭（停机竞态）：降级为 info 并停止后续 Watch
            if (closed.get() || isCausedByRejectedExecution(e) || isChannelShutdown(e)) {
                log.info("etcd 配置热更新: 全量拉取中止（etcd client 已关闭）: {}", e.getMessage());
                return;
            }
            log.error("etcd 配置热更新: 全量拉取失败, e: {}", e.getMessage(), e);
        }

        // Step 2: Watch 增量
        try {
            watcher = etcdClient.getWatchClient().watch(
                    prefixKey,
                    WatchOption.builder().isPrefix(true).build(),
                    new Watch.Listener() {
                        @Override
                        public void onNext(WatchResponse response) {
                            for (WatchEvent event : response.getEvents()) {
                                String key = event.getKeyValue().getKey().toString(StandardCharsets.UTF_8);
                                String interfaceName = extractInterfaceName(key, prefix);
                                if (interfaceName == null) {
                                    continue;
                                }

                                switch (event.getEventType()) {
                                    case PUT -> {
                                        String value = event.getKeyValue().getValue().toString(StandardCharsets.UTF_8);
                                        applyConfig(interfaceName, value, event.getKeyValue().getModRevision());
                                        log.info("etcd 配置热更新: 接口={}, 新配置={}", interfaceName, value);
                                    }
                                    case DELETE -> {
                                        removeConfig(interfaceName, event.getKeyValue().getModRevision());
                                        log.info("etcd 配置热更新: 接口={}, 配置已删除（回退到静态配置）", interfaceName);
                                    }
                                }
                            }
                        }

                        @Override
                        public void onError(Throwable throwable) {
                            if (closed.get() || isChannelShutdown(throwable)) {
                                log.info("etcd 配置热更新 Watch 异常(不再重连): {}", throwable.getMessage());
                                return;
                            }
                            log.error("etcd 配置热更新 Watch 异常: {}", throwable.getMessage(), throwable);
                            scheduleWatchReconnect(1);
                        }

                        @Override
                        public void onCompleted() {
                            log.info("etcd 配置热更新 Watch 结束");
                            if (!closed.get()) {
                                scheduleWatchReconnect(1);
                            }
                        }
                    }
            );
            log.info("etcd 配置热更新 Watch 已启动, 监听前缀: {}", prefix);
        } catch (Exception e) {
            if (isChannelShutdown(e) || isCausedByRejectedExecution(e)) {
                log.info("etcd ConfigWatcher 启动中止: etcd client/channel 已关闭");
                return;
            }
            throw e;
        }
    }

    /**
     * 获取接口的动态配置覆盖
     *
     * @param interfaceName 接口名
     * @return 动态配置覆盖，null 表示无动态配置
     */
    public ConfigOverride getDynamicConfig(String interfaceName) {
        return dynamicConfigs.get(interfaceName);
    }

    /**
     * 关闭配置监听
     */
    public void close() {
        closed.set(true);
        if (watcher != null) {
            watcher.close();
        }
        dynamicConfigs.clear();
        appliedRevisions.clear();
        log.info("etcd 配置热更新 Watch 已关闭");
    }

    // ======================== Watch 自恢复 ========================

    /**
     * 指数退避重连 Watch（带重连次数限制和监控）
     * <p>
     * 退避策略：1s, 2s, 4s, 8s, 16s, 30s（最大 30s）
     * 重连限制：最多重试 10 次，超过后触发告警
     *
     * @param attempt 当前重试次数
     */
    private void scheduleWatchReconnect(int attempt) {
        if (closed.get()) {
            log.info("etcd ConfigWatcher 已关闭, 跳过 Watch 重连");
            return;
        }

        if (attempt > MAX_WATCH_RECONNECT_ATTEMPTS) {
            log.error("etcd ConfigWatcher Watch 重连次数已达上限 {}, 停止重连并触发告警", MAX_WATCH_RECONNECT_ATTEMPTS);
            MetricsManager.increment("etcd.config.watch.reconnect.final_failure");
            return;
        }

        MetricsManager.increment("etcd.config.watch.reconnect.attempt");

        long delayMs = Math.min(1000L * (1L << Math.min(attempt - 1, 5)), 30_000);
        log.info("etcd ConfigWatcher Watch 将在 {}ms 后重连, attempt={}/{}", delayMs, attempt, MAX_WATCH_RECONNECT_ATTEMPTS);

        Thread.ofVirtual().name("etcd-config-watch-reconnect").start(() -> {
            try {
                Thread.sleep(delayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }

            if (closed.get()) {
                return;
            }

            try {
                // 关闭旧 watcher
                if (watcher != null) {
                    try {
                        watcher.close();
                    } catch (Exception ignored) {
                    }
                }
                // 重新启动（内部会先全量拉取再启动 watch）
                start();
                log.info("etcd ConfigWatcher Watch 重连成功");
                MetricsManager.increment("etcd.config.watch.reconnect.success");
            } catch (Exception e) {
                // etcd client 已关闭（线程池终止或 channel 关闭），不再重试
                if (isCausedByRejectedExecution(e) || isChannelShutdown(e)) {
                    log.info("etcd ConfigWatcher 重连中止: etcd client/channel 已关闭");
                    return;
                }
                log.error("etcd ConfigWatcher Watch 重连失败, e: {}", e.getMessage(), e);
                MetricsManager.increment("etcd.config.watch.reconnect.failure");
                scheduleWatchReconnect(attempt + 1);
            }
        });
    }

    /**
     * 判断异常链中是否包含 RejectedExecutionException（线程池已终止）
     */
    private static boolean isCausedByRejectedExecution(Throwable t) {
        while (t != null) {
            if (t instanceof RejectedExecutionException) {
                return true;
            }
            t = t.getCause();
        }
        return false;
    }

    /**
     * 判断异常链中是否包含 Channel shutdown（etcd gRPC channel 已关闭）
     */
    private static boolean isChannelShutdown(Throwable t) {
        while (t != null) {
            String msg = t.getMessage();
            if (msg != null && msg.contains("Channel shutdown")) {
                return true;
            }
            t = t.getCause();
        }
        return false;
    }

    // ======================== 内部方法 ========================

    private void applyConfig(String interfaceName, String json, long revision) {
        if (isStaleRevision(interfaceName, revision)) {
            log.info("etcd 配置热更新: 丢弃乱序/回放事件, interface={}, eventRevision={}, appliedRevision={}",
                    interfaceName, revision, appliedRevisions.get(interfaceName));
            return;
        }
        try {
            ConfigOverride override = ConfigOverride.fromJson(json);
            dynamicConfigs.put(interfaceName, override);
            appliedRevisions.put(interfaceName, revision);
            callback.onConfigChanged(interfaceName, override);
        } catch (Exception e) {
            log.error("etcd 配置热更新: 解析配置失败, interfaceName={}, json={}, e: {}", interfaceName, json, e);
        }
    }

    private void removeConfig(String interfaceName, long revision) {
        if (isStaleRevision(interfaceName, revision)) {
            log.info("etcd 配置热更新: 丢弃乱序/回放删除事件, interface={}, eventRevision={}, appliedRevision={}",
                    interfaceName, revision, appliedRevisions.get(interfaceName));
            return;
        }
        dynamicConfigs.remove(interfaceName);
        appliedRevisions.put(interfaceName, revision);
        callback.onConfigRemoved(interfaceName);
    }

    /** revision 单调守卫：不大于已应用值即视为乱序/重连回放，丢弃（doc/55 §5.4）。 */
    private boolean isStaleRevision(String interfaceName, long revision) {
        Long applied = appliedRevisions.get(interfaceName);
        return applied != null && revision <= applied;
    }

    private String extractInterfaceName(String key, String prefix) {
        if (key.startsWith(prefix) && key.length() > prefix.length()) {
            return key.substring(prefix.length());
        }
        return null;
    }

    // ======================== 数据模型 ========================

    /**
     * 动态配置覆盖（从 etcd 读取的运行时配置）
     * <p>
     * 字段值为 null 表示"未配置"，此时使用 application.conf 的静态配置。
     */
    public record ConfigOverride(
            Long timeout,
            ClusterStrategy cluster,
            Integer retries,
            Map<String, MethodConfig> methods
    ) {
        /**
         * 从 JSON 解析动态配置
         * <p>
         * JSON 格式：
         * <pre>
         * {"timeout":3000,"cluster":"failover","retries":5,
         *  "methods":{"cast":{"timeout":1000},"call":{"cluster":"failover","retries":3}}}
         * </pre>
         */
        public static ConfigOverride fromJson(String json) {
            Long timeout = null;
            ClusterStrategy cluster = null;
            Integer retries = null;
            Map<String, MethodConfig> methods = Collections.emptyMap();

            json = json.trim();
            if (!json.startsWith("{") || !json.endsWith("}")) {
                return new ConfigOverride(null, null, null, Collections.emptyMap());
            }

            // 提取 methods 子对象
            String methodsJson = null;
            String mainJson = json;
            int methodsStart = json.indexOf("\"methods\":{");
            if (methodsStart >= 0) {
                int braceStart = json.indexOf('{', methodsStart + 10);
                int braceEnd = findMatchingBrace(json, braceStart);
                if (braceEnd > braceStart) {
                    methodsJson = json.substring(braceStart + 1, braceEnd);
                    mainJson = json.substring(0, methodsStart) + json.substring(braceEnd + 1);
                }
            }

            // 解析主字段
            mainJson = mainJson.trim();
            if (mainJson.startsWith("{")) {
                mainJson = mainJson.substring(1);
            }
            if (mainJson.endsWith("}")) {
                mainJson = mainJson.substring(0, mainJson.length() - 1);
            }
            mainJson = mainJson.replaceAll(",\\s*$", "").replaceAll("^\\s*,", "");

            String[] pairs = mainJson.split(",");
            for (String pair : pairs) {
                String[] kv = pair.split(":", 2);
                if (kv.length != 2) {
                    continue;
                }
                String key = kv[0].trim().replace("\"", "");
                String value = kv[1].trim().replace("\"", "");
                if (key.isEmpty() || value.isEmpty()) {
                    continue;
                }
                switch (key) {
                    case "timeout" -> timeout = Long.parseLong(value);
                    case "cluster" -> cluster = ClusterStrategy.parse(value);
                    case "retries" -> retries = Integer.parseInt(value);
                }
            }

            // 解析 methods
            if (methodsJson != null && !methodsJson.isBlank()) {
                methods = parseMethodsJson(methodsJson);
            }

            return new ConfigOverride(timeout, cluster, retries, methods);
        }

        /**
         * 解析方法级配置 JSON
         * <p>
         * 格式：{@code "cast":{"timeout":1000},"call":{"cluster":"failover","retries":3}}
         */
        private static Map<String, MethodConfig> parseMethodsJson(String json) {
            Map<String, MethodConfig> result = new HashMap<>();
            // 简易解析：按 "methodName":{...} 模式分割
            int pos = 0;
            while (pos < json.length()) {
                // 找方法名
                int nameStart = json.indexOf('"', pos);
                if (nameStart < 0) {
                    break;
                }
                int nameEnd = json.indexOf('"', nameStart + 1);
                if (nameEnd < 0) {
                    break;
                }
                String methodName = json.substring(nameStart + 1, nameEnd);

                // 找方法配置
                int braceStart = json.indexOf('{', nameEnd);
                if (braceStart < 0) {
                    break;
                }
                int braceEnd = findMatchingBrace(json, braceStart);
                if (braceEnd < 0) {
                    break;
                }

                String methodJson = json.substring(braceStart + 1, braceEnd);
                MethodConfig mc = parseMethodConfig(methodJson);
                result.put(methodName, mc);

                pos = braceEnd + 1;
            }
            return result.isEmpty() ? Collections.emptyMap() : Collections.unmodifiableMap(result);
        }

        private static MethodConfig parseMethodConfig(String json) {
            Long timeout = null;
            ClusterStrategy cluster = null;
            Integer retries = null;
            Boolean idempotent = null;

            String[] pairs = json.split(",");
            for (String pair : pairs) {
                String[] kv = pair.split(":", 2);
                if (kv.length != 2) {
                    continue;
                }
                String key = kv[0].trim().replace("\"", "");
                String value = kv[1].trim().replace("\"", "");
                if (key.isEmpty() || value.isEmpty()) {
                    continue;
                }
                switch (key) {
                    case "timeout" -> timeout = Long.parseLong(value);
                    case "cluster" -> cluster = ClusterStrategy.parse(value);
                    case "retries" -> retries = Integer.parseInt(value);
                    case "idempotent" -> idempotent = Boolean.parseBoolean(value);
                }
            }
            return new MethodConfig(timeout, cluster, retries, idempotent);
        }

        private static int findMatchingBrace(String json, int openBraceIndex) {
            int depth = 0;
            for (int i = openBraceIndex; i < json.length(); i++) {
                char c = json.charAt(i);
                if (c == '{') {
                    depth++;
                } else if (c == '}') {
                    depth--;
                    if (depth == 0) {
                        return i;
                    }
                }
            }
            return -1;
        }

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
            if (methods != null && !methods.isEmpty()) {
                if (sb.length() > 1) {
                    sb.append(", ");
                }
                sb.append("methods=").append(methods);
            }
            return sb.append("}").toString();
        }
    }

    /**
     * 配置变更回调接口
     */
    public interface ConfigChangeCallback {
        /**
         * 配置变更（新增或更新）
         *
         * @param interfaceName 接口名
         * @param override      新的动态配置
         */
        void onConfigChanged(String interfaceName, ConfigOverride override);

        /**
         * 配置删除（回退到静态配置）
         *
         * @param interfaceName 接口名
         */
        void onConfigRemoved(String interfaceName);
    }
}
