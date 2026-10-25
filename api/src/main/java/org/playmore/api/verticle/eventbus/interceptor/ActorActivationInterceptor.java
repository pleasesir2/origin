package org.playmore.api.verticle.eventbus.interceptor;

import io.vertx.core.MultiMap;
import io.vertx.core.Vertx;
import io.vertx.core.eventbus.DeliveryContext;
import io.vertx.core.impl.ContextInternal;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.actor.ActorActivator;
import org.playmore.api.actor.ActorActivatorRegistry;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.api.util.VertxUtil;

/**
 * Actor 激活拦截器 —— 把「投递前确保目标 Actor 驻留」下沉到 EventBus 出站拦截器统一处理。
 * <p>
 * <b>泛化</b>（原 {@code PlayerActivationInterceptor}）：激活域由消息头
 * {@link VertxUtil#HEADER_ACTIVATION_DOMAIN} 显式声明（发送端从
 * {@code InternalAddress.internalEventAddress()} 自动推导），目标由
 * {@link VertxUtil#HEADER_ACTIVATION_TARGET} 声明；本拦截器按域查
 * {@link ActorActivatorRegistry} 并调用 {@link ActorActivator#ensureActive}。
 * <b>不再从地址字符串解析 roleId</b>（原 {@code VertxUtil.parsePlayerRoleId} 的
 * 「最后一个下划线后取数字」启发式，正确性靠巧合 —— 任何以数字结尾的地址都会被误当玩家，B5）。
 * <p>
 * <b>未注册域退化</b>：域未注册激活器（gateway/account/chat 等无激活需求的服务）时，
 * 只是一次注册表查找后直接放行，语义与普通 send 一致。
 * <p>
 * <b>为什么可以在拦截器里做异步等待</b>：{@link DeliveryContext#next()} 允许延迟到任意线程调用
 * （Vert.x 5 的 {@code DeliveryContextBase} 用 {@code AtomicIntegerFieldUpdater} 推进拦截器下标，
 * 明确支持跨线程推进）。本类捕获发起时的 Context，激活完成后回到该 Context 调用 {@code next()}，
 * 既满足跨线程可见性，也保证后续拦截器与编解码运行在原上下文。
 * <p>
 * <b>失败时仍然 next()</b>：激活失败（存档缺失）时不吞掉消息，而是照常投递。
 * 此时目标地址没有 consumer：{@code send} 被 EventBus 丢弃（本类已记指标 + 告警），
 * {@code request} 得到 {@code NO_HANDLERS} 从而让调用方拿到明确失败。
 * 反之若选择「不调用 next()」，{@code request} 的调用方会一直挂到 sendTimeout ——
 * 用超时表达「目标不存在」既慢又难排查。
 * <p>
 * <b>开销</b>：拦截器对<b>每条</b> EventBus 消息都会执行，因此无必达标记的快速路径只做
 * 一次 headers 判空 + 一次 header 取值，随后立即 {@code next()}。
 * <p>
 * <b>顺序性说明</b>：命中激活（需要加载存档）时该消息的投递被推迟，期间发往同一 Actor 的
 * 其他消息可能先到。强顺序需求应在业务侧用 request/reply 串行化。
 *
 * @author zhangpeng
 */
public final class ActorActivationInterceptor {

    private static final Logger log = LogManager.getLogger(ActorActivationInterceptor.class);

    /** 必达投递因目标不可激活而失败的次数（tag: domain, reason）。 */
    private static final String METRIC_ACTIVATE_FAIL = "actor.must_deliver.activate_fail";

    /** 必达投递触发了真实加载部署的次数（命中缓存不计；tag: domain）。 */
    private static final String METRIC_ACTIVATE_LATENCY = "actor.must_deliver.activate_latency";

    private ActorActivationInterceptor() {
    }

    /**
     * 注册出站拦截器。应在 Vert.x 创建后、任何组件启动前调用。
     * <p>
     * 各服务统一注册即可：未注册激活器的域（gateway / account / chat）里
     * 本拦截器只是一次注册表查找后直接放行。
     *
     * @param vertx Vert.x 实例
     */
    public static void register(Vertx vertx) {
        vertx.eventBus().addOutboundInterceptor(ActorActivationInterceptor::intercept);
        log.info("Actor 激活拦截器已注册（必达投递由消息头 {} + {} + {} 声明）",
                VertxUtil.HEADER_MUST_DELIVER, VertxUtil.HEADER_ACTIVATION_DOMAIN,
                VertxUtil.HEADER_ACTIVATION_TARGET);
    }

    // 包可见，便于单元测试（正常经由 register() 挂到 EventBus）
    static void intercept(DeliveryContext<Object> ctx) {
        MultiMap headers = ctx.message().headers();
        // 快速路径：绝大多数消息没有必达标记
        if (headers == null || !VertxUtil.MUST_DELIVER_ON.equals(headers.get(VertxUtil.HEADER_MUST_DELIVER))) {
            ctx.next();
            return;
        }

        String domain = headers.get(VertxUtil.HEADER_ACTIVATION_DOMAIN);
        String targetId = headers.get(VertxUtil.HEADER_ACTIVATION_TARGET);
        if (domain == null || targetId == null) {
            log.warn("消息带必达标记但缺少激活域/目标头, domain: {}, target: {}, address: {}",
                    domain, targetId, ctx.message().address());
            ctx.next();
            return;
        }

        ActorActivator activator = ActorActivatorRegistry.lookup(domain);
        if (activator == null) {
            // 未注册的域：退化为普通投递，语义与普通 send 一致
            ctx.next();
            return;
        }

        // 捕获发起上下文：激活完成后回到它调用 next()，保证后续拦截器/编解码运行在原上下文
        ContextInternal origin = (ContextInternal) Vertx.currentContext();
        long startMs = System.currentTimeMillis();
        String address = ctx.message().address();

        activator.ensureActive(targetId, headers).onComplete(ar -> {
            if (ar.failed()) {
                MetricsManager.increment(METRIC_ACTIVATE_FAIL, "domain", domain, "reason", "error");
                log.error("必达投递激活异常, domain: {}, target: {}, address: {}", domain, targetId, address, ar.cause());
            } else if (!Boolean.TRUE.equals(ar.result())) {
                MetricsManager.increment(METRIC_ACTIVATE_FAIL, "domain", domain, "reason", "absent");
                log.warn("必达投递激活失败(存档缺失), domain: {}, target: {}, address: {}", domain, targetId, address);
            } else {
                long cost = System.currentTimeMillis() - startMs;
                if (cost > 0) {
                    // 命中活跃缓存时 ensureActive 同步返回，耗时 0，不记录以免污染分位数
                    MetricsManager.cachedTimer(METRIC_ACTIVATE_LATENCY, "domain", domain)
                            .record(cost, java.util.concurrent.TimeUnit.MILLISECONDS);
                }
            }
            resume(origin, ctx);
        });
    }

    /**
     * 回到发起上下文继续投递。
     * <p>
     * 激活可能已在其它线程（Mongo 回调 / 部署回调）完成，直接 {@code next()} 会让后续
     * 拦截器与消息投递跑在非预期线程上；回到原 Context 既保证线程语义，也提供 happens-before。
     * 无原上下文（纯外部线程发起）时只能就地推进。
     */
    private static void resume(ContextInternal origin, DeliveryContext<Object> ctx) {
        if (origin == null) {
            ctx.next();
            return;
        }
        origin.runOnContext(v -> ctx.next());
    }
}
