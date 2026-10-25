package org.playmore.common.transport.component;

import com.google.inject.Inject;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.transport.TransportLauncher;
import org.playmore.common.transport.grpc.interceptor.MetricsInterceptor;
import org.playmore.common.transport.grpc.interceptor.RpcInterceptorChain;
import org.playmore.common.transport.grpc.tracing.OTelInitializer;
import org.playmore.common.transport.grpc.tracing.TracingInterceptor;

/**
 * gRPC 传输层公共生命周期组件（供 game / gateway / chat / account 复用）
 * <p>
 * 职责：
 * <ol>
 *   <li>注册通用 RPC 拦截器（Metrics + Tracing）</li>
 *   <li>启动 {@link TransportLauncher}（gRPC Server + Client + etcd 注册发现）</li>
 * </ol>
 * <p>
 * <b>OpenTelemetry SDK 单所有者</b>（见 doc/refactor/opentelemetry-tracing-unification-plan.md §5.2）：
 * SDK 由启动期 {@code -javaagent} 的 OTel Java Agent 提供并管理生命周期，本组件
 * <b>不再</b>初始化 / 关闭 OTel SDK。服务名与导出配置全部走标准 {@code OTEL_*} 环境变量
 * （{@code OTEL_SERVICE_NAME} / {@code OTEL_EXPORTER_OTLP_ENDPOINT} / {@code OTEL_TRACES_SAMPLER}）。
 * 未加载 Agent 时 {@link OTelInitializer#isEnabled()} 为 false，追踪自动退化为 noop。
 * <p>
 * 注：RPC 消息分发为 codegen 生成的 {@code RpcXxxServiceSink} 接口 +
 * Guice 绑定（业务在所属模块实现 sink），不再经过注册表。
 *
 * @author zhangpeng
 */
@Log4j2
@AutoBind
public class GrpcTransportComponent implements ComponentLifecycle {

    private final TransportLauncher transportLauncher;

    @Inject
    public GrpcTransportComponent(TransportLauncher transportLauncher) {
        this.transportLauncher = transportLauncher;
    }

    @Override
    public String name() {
        return "grpc-transport";
    }

    @Override
    public void start() {
        try {
            // Step 1: 注册通用 RPC 拦截器
            registerInterceptors();

            // Step 2: 启动传输层（gRPC Server + Client + Watch；etcd 注册延迟到 afterStart）
            transportLauncher.start();

            // Step 3: 探测并打印 OTel SDK 状态（SDK 本身由 Java Agent 作为唯一所有者提供）
            log.info("[start] OpenTelemetry 状态: sdkInstalled={}（{}）", OTelInitializer.isEnabled(),
                    OTelInitializer.isEnabled()
                            ? "已检测到 Agent 提供的 SDK，自定义埋点生效"
                            : "未检测到 OTel Java Agent，自定义埋点退化为 noop（日志将无 trace_id 关联）");
        } catch (Exception e) {
            throw new RuntimeException("启动 gRPC 传输层失败", e);
        }
    }

    /**
     * 注册通用 RPC 拦截器链并冻结（doc/refactor/55 §8.1）
     * <p>
     * 冻结后运行期禁止再注册；按 {@code (order, 注册序)} 稳定排序，
     * 接口拦截计划在首次 RPC 时按 {@code bind(interfaceName)} 预计算。
     */
    private void registerInterceptors() {
        RpcInterceptorChain chain = RpcInterceptorChain.getInstance();
        chain.addInterceptor(new MetricsInterceptor());
        // TracingInterceptor 内部会检查 OTelInitializer.isEnabled()，未启用时为 noop
        chain.addInterceptor(new TracingInterceptor());
        chain.freeze();
        log.info("[start] RPC 拦截器链注册并冻结完成, 共 {} 个拦截器", chain.size());
    }

    @Override
    public void afterStart() {
        try {
            // 所有组件 start 完成后才注册到 etcd：节点对外可见即代表全组件就绪，
            // 避免其他节点把 RPC 流量打到半就绪进程；注册失败 fail-fast 中断启动
            transportLauncher.registerSelf();
            log.info("[afterStart] etcd 服务注册完成（所有组件就绪后才对外发布）");
        } catch (Exception e) {
            throw new RuntimeException("etcd 服务注册失败", e);
        }
    }

    @Override
    public void beforeStop() {
        log.info("[stop] 正在关闭 gRPC 传输层...");
    }

    @Override
    public void stop() {
        // OTel SDK 生命周期归 Agent 所有（进程退出时 Agent 自行 flush），此处不再 shutdown
        transportLauncher.shutdown();
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }
}
