package org.playmore.common.transport.grpc.interceptor;

import org.junit.BeforeClass;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * 拦截器链两阶段生命周期与分配路径测试（doc/refactor/55 §12.4）。
 * <p>
 * 链为全局单例，{@code @BeforeClass} 一次性乱序注册全部夹具拦截器并 freeze，
 * 各测试方法用<b>独立 interfaceName</b> 绑定各自的计划，互不串扰。
 * 全部拦截器事件写入<b>共享时间线</b>，可断言跨拦截器的 begin/complete/retry 全局顺序。
 *
 * @author playmore
 */
public class RpcInterceptorChainTest {

    /** 跨拦截器全局事件时间线（每个事件带拦截器名前缀）。 */
    private static final List<String> TIMELINE = new CopyOnWriteArrayList<>();

    /** 可配置记录型拦截器：supports 限定接口 / begin 可抛 / 返回可空状态 / complete 可抛。 */
    private static final class RecordingInterceptor implements RpcInterceptor {
        final String name;
        final boolean stateful;
        final boolean throwOnBegin;
        final boolean throwOnComplete;
        final int order;
        final List<String> interfaces;
        final AtomicInteger supportsCalls = new AtomicInteger();

        RecordingInterceptor(String name, boolean stateful, boolean throwOnBegin,
                             boolean throwOnComplete, int order, String... interfaces) {
            this.name = name;
            this.stateful = stateful;
            this.throwOnBegin = throwOnBegin;
            this.throwOnComplete = throwOnComplete;
            this.order = order;
            this.interfaces = List.of(interfaces);
        }

        @Override
        public boolean supports(String interfaceName) {
            supportsCalls.incrementAndGet();
            return interfaces.contains(interfaceName);
        }

        @Override
        public int order() {
            return order;
        }

        @Override
        public InterceptorState begin(RpcContext context) {
            TIMELINE.add("begin:" + name);
            if (throwOnBegin) {
                throw new IllegalStateException("begin-boom-" + name);
            }
            return stateful ? new InterceptorState() {
                @Override
                public void complete(RpcContext ctx, long costMs, Throwable error) {
                }

                @Override
                public void onRetry(RpcContext ctx, int attempt, Throwable error) {
                    TIMELINE.add("retry:" + name + ":" + attempt);
                }
            } : null;
        }

        @Override
        public void complete(RpcContext context, InterceptorState state, long costMs, Throwable error) {
            TIMELINE.add("complete:" + name + ":" + (error == null ? "ok" : "err"));
            if (throwOnComplete) {
                throw new IllegalStateException("complete-boom-" + name);
            }
        }
    }

    private static final RecordingInterceptor NULL_STATE =
            new RecordingInterceptor("nullState", false, false, false, 0,
                    "iface.noop", "iface.dual", "iface.order");
    private static final RecordingInterceptor A =
            new RecordingInterceptor("A", true, false, false, 1,
                    "iface.single", "iface.dual", "iface.order", "iface.multi",
                    "iface.rollback", "iface.completeBoom", "iface.countA");
    private static final RecordingInterceptor B =
            new RecordingInterceptor("B", true, false, false, 2,
                    "iface.order", "iface.multi", "iface.rollback", "iface.completeBoom",
                    "iface.countA");
    private static final RecordingInterceptor C =
            new RecordingInterceptor("C", true, false, false, 3,
                    "iface.multi", "iface.completeBoom");
    private static final RecordingInterceptor BOOM_BEGIN =
            new RecordingInterceptor("boomBegin", true, true, false, 4, "iface.rollback");
    private static final RecordingInterceptor BOOM_COMPLETE =
            new RecordingInterceptor("boomComplete", true, false, true, 5, "iface.completeBoom");

    @BeforeClass
    public static void registerAndFreeze() {
        RpcInterceptorChain chain = RpcInterceptorChain.getInstance();
        // 故意乱序注册：验证 freeze 按 (order, 注册序) 稳定排序而非注册顺序
        chain.addInterceptor(A);             // order 1
        chain.addInterceptor(BOOM_BEGIN);    // order 4
        chain.addInterceptor(NULL_STATE);    // order 0
        chain.addInterceptor(B);             // order 2
        chain.addInterceptor(BOOM_COMPLETE); // order 5
        chain.addInterceptor(C);             // order 3
        chain.freeze();
        assertTrue(chain.isFrozen());
        assertEquals(6, chain.size());
    }

    private static RpcContext ctx(String iface) {
        return new RpcContext(iface, "m", -1, RpcContext.CallType.CAST);
    }

    // ==================== 生命周期（doc/55 §8.1） ====================

    /** freeze 后禁止再注册（运行期拦截器集合不可变）。 */
    @Test
    public void addAfterFreezeThrows() {
        assertThrows(IllegalStateException.class, () -> RpcInterceptorChain.getInstance()
                .addInterceptor(new RecordingInterceptor("late", false, false, false, 0, "x")));
    }

    /** freeze 幂等（重复调用无副作用，不抛异常）。 */
    @Test
    public void freezeIsIdempotent() {
        RpcInterceptorChain.getInstance().freeze();
        assertTrue(RpcInterceptorChain.getInstance().isFrozen());
    }

    // ==================== 计划绑定（doc/55 §8.2） ====================

    /** 同接口重复 bind 复用同一计划；supports 每接口每拦截器只计算一次。 */
    @Test
    public void supportsComputedOncePerInterfaceAndPlanReused() {
        int before = A.supportsCalls.get();
        InterceptorPlan first = RpcInterceptorChain.getInstance().bind("iface.countA");
        int afterFirst = A.supportsCalls.get();
        assertEquals(before + 1, afterFirst);
        InterceptorPlan second = RpcInterceptorChain.getInstance().bind("iface.countA");
        assertSame(first, second);
        assertEquals(afterFirst, A.supportsCalls.get()); // 第二次 bind 走缓存，supports 不再触发
    }

    /** 无适用拦截器的接口得到共享 EMPTY 计划，begin 返回共享 NOOP 单例（零分配路径）。 */
    @Test
    public void emptyPlanBeginsNoopSingleton() {
        InterceptorPlan plan = RpcInterceptorChain.getInstance().bind("iface.unsupported");
        assertEquals(0, plan.size());
        assertSame(InterceptorPlan.EMPTY, plan);
        assertSame(RpcInvocation.NOOP, plan.begin(ctx("iface.unsupported")));
        assertSame(RpcInvocation.NOOP, plan.begin(ctx("iface.unsupported")));
    }

    // ==================== begin 分配路径（doc/55 §8.3） ====================

    /** 单拦截器返回 null 状态 → NOOP：begin 有副作用、不触发 complete（null 即放弃回调）。 */
    @Test
    public void nullStateOnlyReturnsNoop() {
        TIMELINE.clear();
        InterceptorPlan plan = RpcInterceptorChain.getInstance().bind("iface.noop");
        assertEquals(1, plan.size());
        RpcInvocation invocation = plan.begin(ctx("iface.noop"));
        assertSame(RpcInvocation.NOOP, invocation);
        invocation.complete(null);
        assertEquals(List.of("begin:nullState"), TIMELINE);
    }

    /** 单非空状态 → complete 恰好一次（exactly-once 幂等）。 */
    @Test
    public void singleStateCompletesExactlyOnce() {
        TIMELINE.clear();
        InterceptorPlan plan = RpcInterceptorChain.getInstance().bind("iface.single");
        assertEquals(1, plan.size());
        RpcInvocation invocation = plan.begin(ctx("iface.single"));
        invocation.complete(null);
        invocation.complete(null); // 第二次被忽略
        assertEquals(List.of("begin:A", "complete:A:ok"), TIMELINE);
    }

    /**
     * 一空一实两个拦截器 → 单状态路径（延迟数组分配）；null 状态拦截器按契约放弃
     * complete 回调（{@link RpcInterceptor#begin}：null = 无异步资源也无需清理）。
     */
    @Test
    public void dualWithOneStatefulTakesSinglePathAndNullStateSkipped() {
        TIMELINE.clear();
        InterceptorPlan plan = RpcInterceptorChain.getInstance().bind("iface.dual");
        assertEquals(2, plan.size());
        RpcInvocation invocation = plan.begin(ctx("iface.dual"));
        invocation.complete(null);
        // begin 顺序：nullState(0) → A(1)；complete 只回调非空状态的 A
        assertEquals(List.of("begin:nullState", "begin:A", "complete:A:ok"), TIMELINE);
    }

    /** 多状态：begin 按 order 升序、onRetry 顺序转发、complete 逆序。 */
    @Test
    public void multiStateBeginsInOrderAndCompletesInReverse() {
        TIMELINE.clear();
        InterceptorPlan plan = RpcInterceptorChain.getInstance().bind("iface.multi");
        assertEquals(3, plan.size());
        RpcInvocation invocation = plan.begin(ctx("iface.multi"));
        invocation.onRetry(2, new RuntimeException("boom"));
        invocation.complete(null);
        // 冻结后顺序 A(1) B(2) C(3) —— begin/retry 正序、complete 逆序
        assertEquals(List.of(
                "begin:A", "begin:B", "begin:C",
                "retry:A:2", "retry:B:2", "retry:C:2",
                "complete:C:ok", "complete:B:ok", "complete:A:ok"), TIMELINE);
    }

    // ==================== 异常语义（doc/55 §8.4） ====================

    /** begin 中途失败：已 begin 的拦截器逆序 complete(err) 回滚后异常传播。 */
    @Test
    public void beginFailureRollsBackCompletedStatesInReverse() {
        TIMELINE.clear();
        InterceptorPlan plan = RpcInterceptorChain.getInstance().bind("iface.rollback");
        // 冻结后顺序 A(1) → B(2) → boomBegin(4)，boomBegin 的 begin 抛出
        try {
            plan.begin(ctx("iface.rollback"));
            fail("begin 应当抛出 IllegalStateException");
        } catch (IllegalStateException e) {
            assertEquals("begin-boom-boomBegin", e.getCause().getMessage());
        }
        // A、B 逆序回滚 complete(err)
        assertEquals(List.of("begin:A", "begin:B", "begin:boomBegin",
                "complete:B:err", "complete:A:err"), TIMELINE);
    }

    /** complete 异常互不阻断：某个拦截器 complete 抛出，其余拦截器仍逆序正常完成。 */
    @Test
    public void completeFailureIsolatedFromOtherInterceptors() {
        TIMELINE.clear();
        InterceptorPlan plan = RpcInterceptorChain.getInstance().bind("iface.completeBoom");
        // 冻结后顺序 A(1) B(2) C(3) boomComplete(5)
        RpcInvocation invocation = plan.begin(ctx("iface.completeBoom"));
        invocation.complete(null); // boomComplete 的 complete 抛出但被吞掉
        assertEquals(List.of(
                "begin:A", "begin:B", "begin:C", "begin:boomComplete",
                "complete:boomComplete:ok", "complete:C:ok", "complete:B:ok", "complete:A:ok"),
                TIMELINE);
    }
}
