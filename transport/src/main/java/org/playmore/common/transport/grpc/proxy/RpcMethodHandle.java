package org.playmore.common.transport.grpc.proxy;

import com.google.protobuf.Descriptors;
import io.vertx.grpc.common.ServiceMethod;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.RpcMetric;
import org.playmore.common.transport.grpc.router.MethodGovernance;
import org.playmore.common.transport.grpc.router.ServiceRouter;

/**
 * 单个 RPC 方法的调用句柄（doc/refactor/55 §4.3）。
 * <p>
 * 生成的 {@code RpcXxxServiceClientProxy} 每方法持有一个本句柄（经
 * {@link RpcCallRuntime#methodHandle} 创建，构造期零 router 触达），聚合：
 * <ul>
 *   <li>方法身份（interfaceName / methodName / ServiceMethod / route_meta 描述符）；</li>
 *   <li>治理快照 {@code (configVersion, interfaceRevision, MethodGovernance)} ——
 *   <b>volatile 整体发布，禁止逐字段 volatile</b>（防配置更新期新旧撕裂）。</li>
 * </ul>
 * 热路径（{@link #governance}）：
 * <pre>
 * volatile 读快照 → 读 router.currentConfigVersion() → 版本相等即返回（零 Map 查找）
 *   不等 → per-handle 短临界区：接口修订相等仅追平版本戳（O(1)，复用原治理对象），
 *  修订也变才 resolveGovernance 一次性重解析（doc/55 §5.3）
 * </pre>
 * 只缓存治理决策；实时节点选择 / 负载均衡 / 健康过滤仍由 router 每次调用实时计算
 * （doc/55 §11，节点上下线不要求重建本句柄）。
 *
 * @author playmore
 */
public final class RpcMethodHandle {

    private final String interfaceName;
    private final String methodName;
    private final ServiceMethod<?, ?> serviceMethod;
    private final Descriptors.FieldDescriptor routeMetaField;

    /** 治理快照：null 直到首次调用；只经本类整体替换。 */
    private volatile GovernanceSnapshot snapshot;

    RpcMethodHandle(String interfaceName, String methodName,
        ServiceMethod<?, ?> serviceMethod, Descriptors.FieldDescriptor routeMetaField) {
        this.interfaceName = interfaceName;
        this.methodName = methodName;
        this.serviceMethod = serviceMethod;
        this.routeMetaField = routeMetaField;
    }

    public String interfaceName() {
        return interfaceName;
    }

    public String methodName() {
        return methodName;
    }

    public ServiceMethod<?, ?> serviceMethod() {
        return serviceMethod;
    }

    public Descriptors.FieldDescriptor routeMetaField() {
        return routeMetaField;
    }

    /**
     * 取当前治理快照（热路径）。
     * <p>
     * 版本一致时仅 1 次 volatile 读 + 1 次 AtomicLong 读；配置变更是低频事件，
     * per-handle monitor 不污染稳态热路径。多线程并发刷新时双检保证只解析一次。
     */
    public MethodGovernance governance(ServiceRouter router) {
        GovernanceSnapshot cached = snapshot;
        long version = router.currentConfigVersion();
        if (cached != null && cached.configVersion() == version) {
            return cached.governance();
        }

        // 慢路径（首调 / 配置版本变更）：解析与发布必须同在临界区内 ——
        // 若把 snapshot 赋值移出锁外，两个线程可能各自解析后乱序写回，
        // 造成旧版本快照覆盖新版本快照（丢失更新）。
        synchronized (this) {
            cached = snapshot;
            long current = router.currentConfigVersion();
            if (cached != null && cached.configVersion() == current) {
                return cached.governance();
            }
            long revision = router.interfaceConfigRevision(interfaceName);
            if (cached != null && cached.interfaceRevision() == revision) {
                // 接口配置未变（他接口变更引发的全局版本 bump）：仅追平版本戳（doc/55 §5.3）
                snapshot = new GovernanceSnapshot(current, revision, cached.governance());
                return cached.governance();
            }
            MethodGovernance governance = router.resolveGovernance(interfaceName, methodName);
            snapshot = new GovernanceSnapshot(current, revision, governance);
            MetricsManager.increment(RpcMetric.GOVERNANCE_RESOLVE, "interface", interfaceName);
            return governance;
        }
    }

    /**
     * 治理快照（doc/55 §4.2）：整体 volatile 发布，版本戳 + 接口修订 + 不可变治理参数。
     */
    private record GovernanceSnapshot(long configVersion, long interfaceRevision,
        MethodGovernance governance) {
    }
}
