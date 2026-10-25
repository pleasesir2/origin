package org.playmore.common.transport.grpc.interceptor;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * RPC 拦截器链（点对点 / 广播统一）—— 两阶段生命周期（doc/refactor/55 §8.1）。
 * <pre>
 * BUILDING（GrpcTransportComponent 启动期 addInterceptor）
 *   → freeze()：按 (order ASC, 注册序 ASC) 稳定排序，冻结为不可变数组
 * FROZEN：bind(interfaceName) → InterceptorPlan（supports 只在此时计算一次）
 * </pre>
 * <ul>
 *   <li>{@link #addInterceptor} 在 freeze 后抛 {@link IllegalStateException}（运行期禁止注册）；</li>
 *   <li>{@link #bind} 在 freeze 前抛 {@link IllegalStateException}（避免绑定到可变链后拿到过期计划）；
 *       生产顺序由 {@code GrpcTransportComponent.start()} 保证 —— 先注册并冻结拦截器，
 *       再启动 TransportLauncher（router 就绪），任何 RPC 调用到达时链必定已冻结；</li>
 *   <li>接口计划按 {@code interfaceName} 缓存（{@code supports} 每接口每拦截器只算一次），
 *       冻结后永不失效。</li>
 * </ul>
 * 旧同步模型（beforeCall/afterCall）与每次调用现场筛选 supports 的路径已随本改造退役，
 * 详见 doc/refactor/55。
 *
 * @author zhangpeng
 */
public final class RpcInterceptorChain {

    private static final Logger log = LogManager.getLogger(RpcInterceptorChain.class);

    /** 全局单例（由 GrpcTransportComponent 启动期装配） */
    private static final RpcInterceptorChain INSTANCE = new RpcInterceptorChain();

    /** 注册记录（仅 BUILDING 期使用，freeze 后清空）；order 排序键 + 注册序稳定排序键。 */
    private record Registration(long sequence, RpcInterceptor interceptor) {
        int order() {
            return interceptor.order();
        }
    }

    private final List<Registration> registrations = new ArrayList<>();

    /** 接口 → 不可变拦截计划缓存（freeze 后填充，永不失效）。 */
    private final ConcurrentHashMap<String, InterceptorPlan> plans = new ConcurrentHashMap<>();

    /** 冻结后的全量拦截器（按 order/注册序稳定排序）；null 表示仍处于 BUILDING。 */
    private volatile RpcInterceptor[] frozenInterceptors;

    /** 注册序号（BUILDING 期，this 守护）。 */
    private long registrationSequence;

    private RpcInterceptorChain() {
    }

    /**
     * 获取全局拦截器链单例
     */
    public static RpcInterceptorChain getInstance() {
        return INSTANCE;
    }

    /**
     * 拦截器数量（BUILDING 期为已注册数，FROZEN 期为冻结数组长度）
     */
    public synchronized int size() {
        RpcInterceptor[] frozen = frozenInterceptors;
        return frozen != null ? frozen.length : registrations.size();
    }

    /**
     * 是否已冻结
     */
    public boolean isFrozen() {
        return frozenInterceptors != null;
    }

    /**
     * 注册拦截器（仅 BUILDING 期允许；按 order 稳定排序参与冻结）
     *
     * @throws IllegalStateException 链已冻结（运行期禁止注册）
     */
    public synchronized void addInterceptor(RpcInterceptor interceptor) {
        Objects.requireNonNull(interceptor, "interceptor");
        if (frozenInterceptors != null) {
            throw new IllegalStateException("RPC 拦截器链已 freeze，禁止运行期注册拦截器"
                    + "（doc/refactor/55 §8.1）: " + interceptor.getClass().getName());
        }
        registrations.add(new Registration(registrationSequence++, interceptor));
    }

    /**
     * 冻结：按 {@code (order ASC, 注册序 ASC)} 稳定排序并转不可变数组；幂等（重复调用无副作用）。
     */
    public synchronized void freeze() {
        if (frozenInterceptors != null) {
            return;
        }
        frozenInterceptors = registrations.stream()
                .sorted(Comparator.comparingInt(Registration::order)
                        .thenComparingLong(Registration::sequence))
                .map(Registration::interceptor)
                .toArray(RpcInterceptor[]::new);
        registrations.clear();
        log.info("RPC 拦截器链已冻结, 共 {} 个拦截器, 执行顺序: {}",
                frozenInterceptors.length,
                Arrays.stream(frozenInterceptors).map(i -> i.getClass().getSimpleName()).toList());
    }

    /**
     * 绑定接口拦截计划（doc/55 §8.2）：首次绑定对该接口执行一次 supports 筛选，
     * 之后同接口复用同一 {@link InterceptorPlan}。
     *
     * @throws IllegalStateException 链尚未 freeze（注册/冻结必须先于任何 RPC 调用）
     */
    public InterceptorPlan bind(String interfaceName) {
        RpcInterceptor[] frozen = frozenInterceptors;
        if (frozen == null) {
            throw new IllegalStateException("RPC 拦截器链尚未 freeze，禁止绑定接口拦截计划: " + interfaceName
                    + "（拦截器注册与冻结由 GrpcTransportComponent 启动期完成，必须早于任何 RPC 调用）");
        }
        return plans.computeIfAbsent(interfaceName, name -> buildPlan(frozen, name));
    }

    /** 冷路径：接口级 supports 筛选（此处允许临时容器；begin 热路径禁止，见 RpcHotPathArchTest）。 */
    private static InterceptorPlan buildPlan(RpcInterceptor[] frozen, String interfaceName) {
        List<RpcInterceptor> applicable = new ArrayList<>(frozen.length);
        for (RpcInterceptor interceptor : frozen) {
            if (interceptor.supports(interfaceName)) {
                applicable.add(interceptor);
            }
        }
        return applicable.isEmpty() ? InterceptorPlan.EMPTY
                : new InterceptorPlan(applicable.toArray(new RpcInterceptor[0]));
    }
}
