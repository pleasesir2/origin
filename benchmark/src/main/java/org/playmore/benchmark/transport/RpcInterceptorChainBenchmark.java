package org.playmore.benchmark.transport;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.playmore.common.transport.grpc.interceptor.InterceptorPlan;
import org.playmore.common.transport.grpc.interceptor.RpcContext;
import org.playmore.common.transport.grpc.interceptor.RpcInterceptor;
import org.playmore.common.transport.grpc.interceptor.RpcInterceptorChain;
import org.playmore.common.transport.grpc.interceptor.RpcInvocation;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * 拦截器链 begin 热路径基准（doc/refactor/55 §13.2）。
 * <p>
 * 经 supports 按 interfaceName 过滤构造不同规模的计划（全局单例链一次冻结，
 * 各基准方法绑定独立接口计划，互不干扰）：emptyPlan → NOOP 单例（零分配）、
 * singleNullState → NOOP、singleStateful → Single、dualOneStateful → 延迟数组分配、
 * multi2/multi4 → Multi；legacyBeginWithFiltering 为旧实现基线
 * （每次调用现场 supports 筛选 + 2 ArrayList + 2 次 toArray）。
 * 运行：mvn -pl benchmark package -DskipTests 后
 * java -jar benchmark/target/benchmarks.jar RpcInterceptorChainBenchmark
 *
 * @author playmore
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgs = {"-Xms512m", "-Xmx512m"})
public class RpcInterceptorChainBenchmark {

    /** 定参拦截器：supports 按 interfaceName 精确匹配，begin 返回可配置的空/非空状态。 */
    private static final class BenchInterceptor implements RpcInterceptor {
        private final Set<String> interfaces;
        private final boolean stateful;
        private final InterceptorState sharedState = new InterceptorState() {
            @Override
            public void complete(RpcContext ctx, long costMs, Throwable error) {
            }
        };

        BenchInterceptor(boolean stateful, String... interfaces) {
            this.stateful = stateful;
            this.interfaces = Set.of(interfaces);
        }

        @Override
        public boolean supports(String interfaceName) {
            return interfaces.contains(interfaceName);
        }

        @Override
        public InterceptorState begin(RpcContext context) {
            return stateful ? sharedState : null;
        }
    }

    private static final String IFACE_EMPTY = "bench.interceptor.empty";
    private static final String IFACE_NULL_STATE = "bench.interceptor.nullState";
    private static final String IFACE_SINGLE = "bench.interceptor.single";
    private static final String IFACE_DUAL = "bench.interceptor.dual";
    private static final String IFACE_MULTI2 = "bench.interceptor.multi2";
    private static final String IFACE_MULTI4 = "bench.interceptor.multi4";
    private static final String IFACE_LEGACY = "bench.interceptor.legacy";

    private InterceptorPlan emptyPlan;
    private InterceptorPlan nullStatePlan;
    private InterceptorPlan singlePlan;
    private InterceptorPlan dualPlan;
    private InterceptorPlan multi2Plan;
    private InterceptorPlan multi4Plan;
    private List<RpcInterceptor> legacyInterceptors;
    private RpcContext legacyCtx;

    @Setup(Level.Trial)
    public void setup() {
        RpcInterceptorChain chain = RpcInterceptorChain.getInstance();
        if (!chain.isFrozen()) {
            chain.addInterceptor(new BenchInterceptor(false, IFACE_NULL_STATE, IFACE_DUAL, IFACE_LEGACY));
            chain.addInterceptor(new BenchInterceptor(true, IFACE_SINGLE, IFACE_DUAL, IFACE_MULTI2,
                    IFACE_MULTI4, IFACE_LEGACY));
            chain.addInterceptor(new BenchInterceptor(true, IFACE_MULTI2, IFACE_MULTI4, IFACE_LEGACY));
            chain.addInterceptor(new BenchInterceptor(true, IFACE_MULTI4, IFACE_LEGACY));
            chain.freeze();
        }
        emptyPlan = chain.bind(IFACE_EMPTY);
        nullStatePlan = chain.bind(IFACE_NULL_STATE);
        singlePlan = chain.bind(IFACE_SINGLE);
        dualPlan = chain.bind(IFACE_DUAL);
        multi2Plan = chain.bind(IFACE_MULTI2);
        multi4Plan = chain.bind(IFACE_MULTI4);
        // 旧实现基线的拦截器集合快照（supports 现场筛选 + 容器分配的旧路径成本）
        legacyInterceptors = List.of(
                new BenchInterceptor(false, IFACE_NULL_STATE, IFACE_DUAL, IFACE_LEGACY),
                new BenchInterceptor(true, IFACE_SINGLE, IFACE_DUAL, IFACE_MULTI2, IFACE_MULTI4, IFACE_LEGACY),
                new BenchInterceptor(true, IFACE_MULTI2, IFACE_MULTI4, IFACE_LEGACY),
                new BenchInterceptor(true, IFACE_MULTI4, IFACE_LEGACY));
        legacyCtx = new RpcContext(IFACE_LEGACY, "m", -1, RpcContext.CallType.CAST);
    }

    private static RpcContext ctx(String iface) {
        return new RpcContext(iface, "m", -1, RpcContext.CallType.CAST);
    }

    @Benchmark
    public RpcInvocation emptyPlanBegin() {
        return emptyPlan.begin(ctx(IFACE_EMPTY));
    }

    @Benchmark
    public RpcInvocation singleNullStateBegin() {
        return nullStatePlan.begin(ctx(IFACE_NULL_STATE));
    }

    @Benchmark
    public RpcInvocation singleStatefulBegin() {
        return singlePlan.begin(ctx(IFACE_SINGLE));
    }

    @Benchmark
    public RpcInvocation dualOneStatefulBegin() {
        return dualPlan.begin(ctx(IFACE_DUAL));
    }

    @Benchmark
    public RpcInvocation multi2StatesBegin() {
        return multi2Plan.begin(ctx(IFACE_MULTI2));
    }

    @Benchmark
    public RpcInvocation multi4StatesBegin() {
        return multi4Plan.begin(ctx(IFACE_MULTI4));
    }

    /** 旧实现基线：每次调用现场 supports 筛选 + 2 ArrayList + 2 次 toArray（改造前固定分配）。 */
    @Benchmark
    public Object legacyBeginWithFiltering() {
        List<RpcInterceptor> applicable = new ArrayList<>(legacyInterceptors.size());
        List<Object> states = new ArrayList<>(legacyInterceptors.size());
        for (RpcInterceptor interceptor : legacyInterceptors) {
            if (!interceptor.supports(IFACE_LEGACY)) {
                continue;
            }
            applicable.add(interceptor);
            states.add(interceptor.begin(legacyCtx));
        }
        return new Object[]{applicable.toArray(), states.toArray()};
    }

    /** 计划 begin 完成后正常回收（complete 逆序 exactly-once），防止状态泄漏影响分配测量。 */
    @Benchmark
    public void multi4BeginThenComplete(Blackhole bh) {
        RpcInvocation invocation = multi4Plan.begin(ctx(IFACE_MULTI4));
        invocation.complete(null);
        bh.consume(invocation);
    }
}
