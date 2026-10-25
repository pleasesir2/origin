package org.playmore.api.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import io.vertx.core.VertxOptions;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.micrometer.Label;
import io.vertx.micrometer.Match;
import io.vertx.micrometer.MatchType;
import io.vertx.micrometer.MetricsDomain;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import lombok.Getter;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.config.AppConfig;
import org.playmore.common.metrics.MetricsManager;

import java.util.EnumSet;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Vert.x 指标装配器（基于 vertx-micrometer-metrics 官方集成）—— 只做 Registry 装配，不做指标记录。
 * <p>
 * <b>职责边界</b>：
 * <ul>
 *   <li>本类：创建 {@link PrometheusMeterRegistry}、注入 {@link VertxOptions}、
 *       挂入 {@link MetricsManager#addRegistry(MeterRegistry)} 全局组合注册中心；</li>
 *   <li>指标记录：一律走 {@code org.playmore.common.metrics.MetricsManager} 静态门面
 *       （NoOp 模式，globalRegistry 始终有效，埋点代码无需保护性检查）。</li>
 * </ul>
 * <p>
 * <b>Vert.x 官方包自动采集的内核指标</b>（无需手动埋点）：
 * <ul>
 *   <li>vertx.eventbus.messages — EventBus 消息发送/接收/处理计数</li>
 *   <li>vertx.eventbus.handlers — EventBus handler 注册数量</li>
 *   <li>vertx.eventbus.pending — EventBus 待处理消息数</li>
 *   <li>vertx.http.server.* — HTTP 请求数/延迟/活跃连接</li>
 *   <li>vertx.pool.* — 线程池/连接池使用率</li>
 *   <li>vertx.verticle.* — Verticle 部署数量</li>
 * </ul>
 * <p>
 * <b>标签过滤策略</b>：
 * 通过 {@link Label} 白名单 + {@link Match} 规则控制标签基数，防止 EventBus 地址等
 * 高基数标签导致 Prometheus 时间序列爆炸。
 *
 * @author playmore
 */
@Log4j2
public final class VertxMetricsBootstrap {

    private static final AtomicBoolean INITIALIZED = new AtomicBoolean(false);

    /**
     * 全局 Prometheus 注册中心（与 Vert.x 共享同一个实例）
     * <p>未启用 metrics 时为 null
     */
    @Getter
    private static PrometheusMeterRegistry prometheusRegistry;

    private VertxMetricsBootstrap() {
    }

    /**
     * 配置 VertxOptions，注入 MicrometerMetricsOptions
     * <p>
     * 必须在 {@code Vertx.vertx(options)} 之前调用。
     * 此方法会创建 {@link PrometheusMeterRegistry}，将其注入到 VertxOptions 中
     * （Vert.x 启动后自动使用此 registry 采集内核指标），并挂入
     * {@link MetricsManager} 的全局组合注册中心（业务门面记录的指标随之导出）。
     * <p>
     * <b>Label 过滤策略</b>：仅保留有限标签集合，屏蔽高基数标签（如 EventBus 地址）。
     * <br>
     * <b>Match 规则</b>：将 PlayerActor 等动态 EventBus 地址合并为统一别名，
     * 防止每个玩家产生独立时间序列。
     *
     * @param options    VertxOptions（将被修改）
     * @param serverType 服务类型标签（如 "game", "gateway", "chat"）
     * @param serverId   服务实例 ID
     */
    public static void configureVertxOptions(VertxOptions options, String serverType, String serverId) {
        if (!INITIALIZED.compareAndSet(false, true)) {
            log.warn("VertxMetricsBootstrap 已经初始化过，忽略重复调用");
            return;
        }

        // 创建 Prometheus 注册中心
        prometheusRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

        // 添加公共标签（所有指标自动携带）
        prometheusRegistry.config().commonTags(
                "server_type", serverType,
                "server_id", serverId
        );

        // 不再显式调用 MetricsManager.addRegistry(prometheusRegistry)：
        // Vert.x 4.5 的 MicrometerMetricsOptions.setMicrometerRegistry(registry) 启动时会
        // 自动把该 registry 注册到 Metrics.globalRegistry（CompositeMeterRegistry）。
        // 若此处再手动 addRegistry 一次，同一个 registry 会在 globalRegistry 的子链中出现两次，
        // 同一个 gauge（vertx.http.server.active.requests 等）被注册两次，触发
        // "This Gauge has been already registered ... registration will be ignored" 告警。
        // 业务侧 MetricsManager 静态门面写入的指标，仍会经 globalRegistry → prometheusRegistry 导出。

        // Prometheus 端口从配置读取（默认 9090，避免与常用 8080 冲突）
        int metricsPort = AppConfig.getInt("metrics.port", 9090);

        // 配置 Vert.x Micrometer 集成（4.5：setMicrometerRegistry 注入自定义 Registry；
        // 必须用旧包 io.micrometer.prometheus.PrometheusMeterRegistry（simpleclient 构件），
        // 否则 BackendRegistries.setupBackend 的 instanceof 分支命中失败，启动即 NoClassDefFoundError）
        MicrometerMetricsOptions metricsOptions = new MicrometerMetricsOptions()
                .setMicrometerRegistry(prometheusRegistry)
                .setPrometheusOptions(new VertxPrometheusOptions()
                        .setEnabled(true)
                        .setStartEmbeddedServer(true)
                        .setEmbeddedServerOptions(new HttpServerOptions().setPort(metricsPort))
                        .setEmbeddedServerEndpoint("/metrics"))
                .setJvmMetricsEnabled(true)
                // ====== 标签过滤：仅保留低基数标签，防止 Prometheus 基数爆炸 ======
                .setLabels(EnumSet.of(
                        Label.HTTP_METHOD,        // HTTP 方法（GET/POST 等，基数极低）
                        Label.HTTP_CODE,          // HTTP 状态码（200/404/500，基数极低）
                        Label.POOL_TYPE,          // 线程池类型（worker/eventLoop，基数极低）
                        Label.EB_SIDE,            // EventBus 消息方向（local/remote，基数 2）
                        // EB_ADDRESS 必须启用：邮箱溢出丢弃（vertx.eventbus.discarded）、
                        // 待处理深度（vertx.eventbus.pending）按地址归因是排障刚需。
                        // 基数由下面的 Match 别名规则兜底收敛（动态后缀地址全部折叠为域别名）。
                        Label.EB_ADDRESS
                        // 注意：不包含 Label.HTTP_PATH — 动态路径也会导致基数爆炸
                ))
                // ====== Match 规则：将动态 EventBus 地址合并为统一别名 ======
                // 归并模型下的地址格式（VertxUtil.buildAddress）：{entry地址}_{实例后缀}，
                // 如 eventbusentry_player_internal_event_100001（PlayerActor 归并入口 + roleId）。
                // 规则按「先具体后兜底」排列（vertx-micrometer 顺序匹配，先命中先生效）：
                // PlayerActor（每玩家一地址 → 基数最高，必须折叠）
                .addLabelMatch(new Match()
                        .setDomain(MetricsDomain.EVENT_BUS)
                        .setLabel("address")
                        .setType(MatchType.REGEX)
                        .setValue("eventbusentry_player_internal_event_.*")
                        .setAlias("player_event"))
                // MongoDbActor（每分片一地址，默认 8 分片）
                .addLabelMatch(new Match()
                        .setDomain(MetricsDomain.EVENT_BUS)
                        .setLabel("address")
                        .setType(MatchType.REGEX)
                        .setValue("eventbusentry_db_internal_event_.*")
                        .setAlias("db_event"))
                // 兜底：任何「带数字后缀」的未知动态地址（register(nua=true) 等新增长尾族）
                // 统一折叠，保证 EB_ADDRESS 启用后基数仍有硬上限
                .addLabelMatch(new Match()
                        .setDomain(MetricsDomain.EVENT_BUS)
                        .setLabel("address")
                        .setType(MatchType.REGEX)
                        .setValue(".*_\\d+$")
                        .setAlias("dynamic_addr"))
                .setEnabled(true);

        options.setMetricsOptions(metricsOptions);

        log.info("VertxMetricsBootstrap 初始化完成, serverType: {}, serverId: {}, metricsPort: {}", serverType, serverId, metricsPort);
    }

    /**
     * 判断是否已初始化（Prometheus 模式）。
     * <p>
     * 注意：即使未初始化，{@link MetricsManager#globalRegistry()} 也始终有效（NoOp 模式），
     * 业务代码无需依赖此方法做保护性检查。此方法仅用于启动阶段判断是否需要做 Prometheus 特有的操作。
     *
     * @return true 表示已初始化（Prometheus 模式）
     */
    public static boolean isInitialized() {
        return INITIALIZED.get();
    }
}
