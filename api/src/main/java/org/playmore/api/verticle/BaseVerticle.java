package org.playmore.api.verticle;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.Message;
import io.vertx.core.eventbus.MessageConsumer;
import io.vertx.core.eventbus.MessageConsumerOptions;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.ThreadContext;
import org.playmore.api.config.AppContext;
import org.playmore.api.lock.LockHeaderCodec;
import org.playmore.api.util.MethodUtil;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.ExternalEventConsumer;
import org.playmore.api.verticle.eventbus.SubscribeDispatcher;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.api.verticle.eventbus.event.InternalAddress;
import org.playmore.api.verticle.manager.ExternalEventManager;
import org.playmore.api.verticle.manager.HotfixServiceReplacer;
import org.playmore.common.config.AppConfig;
import org.playmore.common.lock.CoroutineLineages;
import org.playmore.common.lock.LockPropagation;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ActorMetric;
import org.playmore.common.transport.grpc.tracing.ContextSnapshot;
import org.playmore.common.transport.grpc.tracing.OTelInitializer;
import org.playmore.common.transport.lock.LockContextRuntime;
import org.playmore.common.util.CheckNull;
import org.playmore.common.util.MdcUtil;
import org.playmore.common.util.NumberUtil;
import org.playmore.common.util.VertxHolder;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.playmore.api.util.VertxUtil.buildOptions;

/**
 * @Author: zhangpeng
 * @Date: 2025/02/13/16:57
 * @Description:
 */
@Log4j2
public class BaseVerticle extends AbstractVerticle {

    // ==================== 静态路由表注册中心（类级别共享，零实例内存） ====================

    /**
     * 类级别的 @ExternalSubscribe 路由注册中心（所有同类实例共享，仅 uniqueAddress=true 的事件）
     * <p>
     * 外层 Key: Verticle 的 Class（如 PlayerActor.class）
     * 内层 Map: Address → ExternalEventConsumer（外部事件消费者）
     * <p>
     * 同类 Verticle 绑定的外部单例 Service 完全一致（Guice 单例），
     * 因此外部事件路由表也可以类级别共享，避免每个实例创建独立 HashMap + 方法引用。
     * <p>
     * <b>注意</b>：此表仅存储 uniqueAddress=true 的事件，这些事件通过 INTERNAL_EVENT 归并路径分发。
     * uniqueAddress=false 的广播事件存储在 {@link #CLASS_EXTERNAL_BROADCAST_REGISTRY} 中。
     * <p>
     * <b>热更支持</b>：
     * <ul>
     *   <li>ExternalEventConsumer 内部的 instance/access/methodIndex 是 volatile 可替换的</li>
     *   <li>子类热更时通过 {@link ExternalEventManager#replaceServiceInstance} 原子替换 consumer 内部引用</li>
     *   <li>内层 Map 使用 ConcurrentHashMap，支持热更时动态追加新的路由条目</li>
     * </ul>
     */
    private static final Map<Class<?>, Map<Address, ExternalEventConsumer>> CLASS_EXTERNAL_ROUTE_REGISTRY = new ConcurrentHashMap<>();

    /**
     * 类级别的 @ExternalSubscribe 广播事件注册中心（uniqueAddress=false 的外部事件）
     * <p>
     * 广播事件需要每个 Verticle 实例注册独立的 EventBus consumer，
     * 因此此表仅存储路由信息（Address → ExternalEventConsumer），
     * 实际的 consumer 注册在每个实例的 {@link #registerExistingHotfixBroadcasts} 中完成。
     */
    private static final Map<Class<?>, Map<Address, ExternalEventConsumer>> CLASS_EXTERNAL_BROADCAST_REGISTRY = new ConcurrentHashMap<>();

    /**
     * 管理地址前缀（同类 Verticle 共享同一个管理地址，格式：mgmt_{simpleName}）
     */
    private static final String MGMT_ADDRESS_PREFIX = "mgmt_";

    /**
     * 管理指令：注册广播 consumer
     */
    private static final String MGMT_CMD_REGISTER_BROADCAST = "register_broadcast";

    /**
     * 管理消息 header key：指令类型
     */
    private static final String MGMT_HEADER_CMD = "mgmt_cmd";

    /**
     * 管理消息 header key：广播地址名称
     */
    private static final String MGMT_HEADER_ADDRESS_NAME = "mgmt_address_name";

    // ==================== 编译期分发器缓存（类级别共享） ====================

    /**
     * 编译期生成的 SubscribeDispatcher 缓存（类级别共享）。
     * <p>
     * Key: Verticle 的实际 Class
     * Value: 对应的 SubscribeDispatcher 实例（通过 Class.forName 命名约定加载）
     * <p>
     * 加载失败的类缓存 NULL_DISPATCHER 哨兵值，避免重复加载。
     */
    private static final Map<Class<?>, SubscribeDispatcher> DISPATCHER_CACHE = new ConcurrentHashMap<>();

    /**
     * SubscribeDispatcher 空哨兵值（表示该类没有编译期生成的 Dispatcher）
     */
    private static final SubscribeDispatcher NULL_DISPATCHER = new SubscribeDispatcher() {
        @Override
        public Object dispatch(Object self, Address address, Object payload) {
            return RouteMiss.MISSING;
        }

        @Override
        public void registerBroadcast(Object self) {
            // 无操作
        }
    };

    // ==================== 实例级别字段 ====================

    /**
     * 类级别的 Address.name() → Address 反向映射缓存
     * <p>
     * 用于 dispatchInternalEvent 从 headers 中的字符串还原 Address 枚举实例。
     * 在 register() 和 registerDetail() 完成后，从 internalMethodRouteMap 和 externalRouteMap 的 key 集合构建。
     * 所有同类 Verticle 实例共享同一份缓存。
     */
    private static final Map<Class<?>, Map<String, Address>> CLASS_ADDRESS_NAME_CACHE = new ConcurrentHashMap<>();

    /**
     * 每个 Verticle（如 PlayerActor）的 localConsumer 最大缓冲消息数。
     * 超过此阈值的消息将被 Vert.x 自动丢弃（官方背压机制）。
     * 子类可通过 {@link #maxBufferedMessages()} 覆盖此默认值。
     */
    private static final int DEFAULT_MAX_BUFFERED_MESSAGES = 256;

    /**
     * 每个 Verticle 类解析后的邮箱容量缓存（避免每次注册 consumer 都读一遍配置）。
     */
    private static final Map<Class<?>, Integer> MAILBOX_SIZE_CACHE = new ConcurrentHashMap<>();

    /**
     * 本实例已注册的热更广播地址名集合（实例级去重）。
     * <p>
     * 热更广播事件是「每实例独立 consumer」模型，同一地址在同一实例只能注册一次，
     * 否则 EventBus 会为同地址挂多个 consumer，导致同一条广播被 {@code invoke} 多次。
     * <p>
     * 两个注册来源共享此去重集合，保证幂等：
     * <ul>
     *   <li>{@link #registerExistingHotfixBroadcasts()}：新实例启动时补注册 REGISTRY 中已有的热更广播</li>
     *   <li>{@link #handleRegisterBroadcast(Message)}：在线实例收到热更 publish 管理指令时注册</li>
     * </ul>
     * 二者可能对同一地址交叠触发（新实例启动与热更 publish 并发），靠此集合去重。
     */
    private final Set<String> registeredHotfixBroadcasts = ConcurrentHashMap.newKeySet();

    // ==================== 路由未命中标记 ====================

    /**
     * 路由未命中标记对象。
     * 使用一个独特的对象引用，避免 null 歧义。
     */
    public record RouteMiss() {
        public static final RouteMiss MISSING = new RouteMiss();
    }

    /**
     * EventBus 消费侧 INTERNAL Span 策略（见 doc/refactor/opentelemetry-tracing-unification-plan.md §9.1 / §14.1）：
     * <ul>
     *   <li>{@code off}（默认）：propagate-only——只提取 traceparent 恢复链路 + MDC，
     *       不逐事件建 Span（高频 Actor 内部事件热路径降噪）；</li>
     *   <li>{@code all}：每事件一个 INTERNAL Span（排障期临时开启，Span 量与事件量同阶）。</li>
     * </ul>
     */
    private static final boolean EVENTBUS_SPAN_ALL = "all".equalsIgnoreCase(
            AppConfig.getString("observability.tracing-policy.eventbus-span-mode", "off"));

    @Override
    public void start() throws Exception {
        register();
        registerExternal();
        // 注册管理 consumer（用于热更广播事件时接收注册指令）
        registerMgmtConsumer();
        // 补注册「本实例部署前已发生的热更广播事件」：
        // 广播是每实例独立 consumer，register() 的 registerGeneratedBroadcast() 只覆盖编译期广播，
        // 而 CLASS_EXTERNAL_BROADCAST_REGISTRY 中的热更广播只在热更当时 publish 给了在线实例，
        // 之后新部署的实例不主动补注册就会漏收。必须在 mgmt consumer 就绪后执行（去重集合保证幂等）。
        registerExistingHotfixBroadcasts();
    }

    @Override
    public void stop(io.vertx.core.Promise<Void> stopPromise) {
        try {
            stop();
            stopPromise.complete();
        } catch (Exception e) {
            stopPromise.fail(e);
        }
    }

    /**
     * 构建同类 Verticle 共享的管理地址
     * <p>
     * 格式：mgmt_{simpleName}
     * 同类 Verticle 的所有实例注册同一个地址，热更时通过 publish 一次性通知所有实例。
     * Vert.x EventBus 的 publish 语义保证所有注册了该地址的 consumer 都能收到消息，
     * 且每个 consumer 在自己的 Verticle Context 上执行，天然线程安全。
     *
     * @return 管理地址字符串
     */
    private String buildMgmtAddress() {
        return MGMT_ADDRESS_PREFIX + this.getClass().getSimpleName();
    }

    /**
     * 注册管理 consumer（每个实例一个，用于接收热更指令）
     * <p>
     * 同类 Verticle 的所有实例注册同一个管理地址（如 mgmt_PlayerActor），
     * 热更时通过 EventBus.publish() 一次性通知所有实例。
     * <p>
     * 每个实例的 consumer 运行在自己的 Verticle Context 上（Vert.x 保证），
     * 收到指令后在自己的线程上执行操作，完全符合 Actor 模型的线程安全要求。
     * <p>
     * <b>设计优势</b>：
     * <ul>
     *   <li>无需维护实例列表或地址列表（不存储任何实例引用或地址集合）</li>
     *   <li>无需 stop() 清理（Vert.x undeploy 时自动注销 consumer）</li>
     *   <li>热更时一条 publish 消息即可通知所有同类实例</li>
     * </ul>
     * <p>
     * 当前支持的指令：
     * <ul>
     *   <li>{@link #MGMT_CMD_REGISTER_BROADCAST}：注册新的广播 consumer</li>
     * </ul>
     */
    private void registerMgmtConsumer() {
        String mgmtAddress = buildMgmtAddress();

        // 注册管理 consumer（同类实例共享同一地址，publish 时所有实例都能收到）
        vertx.eventBus().<String>localConsumer(mgmtAddress, message -> {
            String cmd = message.headers().get(MGMT_HEADER_CMD);
            if (MGMT_CMD_REGISTER_BROADCAST.equals(cmd)) {
                handleRegisterBroadcast(message);
            } else {
                log.warn("未知的管理指令: {}, address: {}", cmd, mgmtAddress);
            }
        });
    }

    /**
     * 处理「注册广播 consumer」管理指令
     * <p>
     * 从 message headers 中提取广播地址信息，从 CLASS_EXTERNAL_BROADCAST_REGISTRY 中
     * 查找对应的 ExternalEventConsumer，然后在当前 Verticle 线程上注册独立的 EventBus consumer。
     * <p>
     * 此方法在 Verticle 自己的 Context 上执行（由 Vert.x EventBus consumer 保证），线程安全。
     *
     * @param message 管理消息
     */
    private void handleRegisterBroadcast(Message<String> message) {
        String addressName = message.headers().get(MGMT_HEADER_ADDRESS_NAME);
        if (addressName == null) {
            log.warn("注册广播 consumer 指令缺少地址名称");
            return;
        }

        // 从广播注册表中查找对应的 consumer
        Map<Address, ExternalEventConsumer> broadcastMap = CLASS_EXTERNAL_BROADCAST_REGISTRY.get(this.getClass());
        if (broadcastMap == null) {
            log.warn("注册广播 consumer: 未找到广播注册表, class: {}", this.getClass().getSimpleName());
            return;
        }

        // 通过 addressName 查找 Address
        for (Map.Entry<Address, ExternalEventConsumer> entry : broadcastMap.entrySet()) {
            if (entry.getKey().name().equals(addressName)) {
                doRegisterHotfixBroadcast(entry.getKey(), entry.getValue());
                return;
            }
        }

        log.warn("注册广播 consumer: 未找到地址 {}, class: {}", addressName, this.getClass().getSimpleName());
    }

    /**
     * 新实例启动时补注册「本实例部署前已发生的热更广播事件」。
     * <p>
     * 热更广播采用「每实例独立 consumer」模型：热更时 {@link #notifyLiveInstancesRegisterBroadcast}
     * 只 publish 给了<b>当时在线</b>的实例。此后新部署的 Verticle 实例，其 {@link #register()} 中的
     * {@link #registerGeneratedBroadcast()} 仅注册<b>编译期</b>广播，不会自动挂上热更广播 consumer，
     * 从而漏收热更广播事件。
     * <p>
     * 对比归并事件：热更归并事件存入类级别静态表 {@code CLASS_EXTERNAL_ROUTE_REGISTRY}，新实例的单一
     * 归并入口 consumer 走 {@code dispatchInternalEvent → dispatchExternalRoute} 查该静态表，天然对新实例
     * 生效；而广播是每实例独立 consumer，静态表只是数据源，必须由新实例主动读取并注册。
     * <p>
     * 调用时机：必须在 {@link #registerMgmtConsumer()} 之后（mgmt consumer 就绪后再补注册），
     * 与并发到来的热更 publish 指令交叠时靠 {@link #registeredHotfixBroadcasts} 去重集合保证幂等。
     */
    private void registerExistingHotfixBroadcasts() {
        Map<Address, ExternalEventConsumer> broadcastMap = CLASS_EXTERNAL_BROADCAST_REGISTRY.get(this.getClass());
        if (broadcastMap == null || broadcastMap.isEmpty()) {
            return;
        }
        int count = 0;
        for (Map.Entry<Address, ExternalEventConsumer> entry : broadcastMap.entrySet()) {
            if (doRegisterHotfixBroadcast(entry.getKey(), entry.getValue())) {
                count++;
            }
        }
        if (count > 0) {
            log.info("新实例补注册已有热更广播 consumer: {}, count={}", this.getClass().getSimpleName(), count);
        }
    }

    /**
     * 在当前实例上注册单个热更广播 consumer（幂等）。
     * <p>
     * {@code DynamicBroadcastAddress} 非 {@link InternalAddress}，故 {@link #register(Address, String, Function)}
     * 会以无实例后缀的共享地址 {@code address.getAddress()} 注册 consumer；发送端 {@code publishEvent} 到该
     * 共享地址即可命中，handler 直接调用 {@code consumer.invoke(msg)}，不经过 {@code dispatchInternalEvent}。
     * <p>
     * 通过 {@link #registeredHotfixBroadcasts} 去重：同一地址在本实例只注册一次，避免同地址挂多个
     * consumer 导致广播被重复 invoke。
     *
     * @param address  广播地址（{@code DynamicBroadcastAddress}）
     * @param consumer 外部事件消费者
     * @return true 表示本次实际注册，false 表示已注册过（跳过）
     */
    private boolean doRegisterHotfixBroadcast(Address address, ExternalEventConsumer consumer) {
        // 幂等：同一地址在本实例只注册一次
        if (!registeredHotfixBroadcasts.add(address.name())) {
            return false;
        }
        String consumerName = "ext_broadcast_hotfix_" + address.name();
        register(address, consumerName, msg -> {
            try {
                return consumer.invoke(msg);
            } catch (Throwable t) {
                throw new RuntimeException(t);
            }
        });
        log.info("热更广播 consumer 注册成功: {}, address: {}", this.getClass().getSimpleName(), address.name());
        return true;
    }

    /**
     * 注册外部事件总线消费者。
     * <p>
     * 委托给编译期生成的 dispatcher.registerExternal()：
     * <ol>
     *   <li>设置 dispatcher 的 static volatile Service 字段（幂等）</li>
     *   <li>注册 consumer 到 ExternalEventManager（幂等，用于热更兼容）</li>
     * </ol>
     */
    private void registerExternal() {
        if (!AppContext.isInitialized()) {
            return;
        }
        ExternalEventManager manager = AppContext.getBean(ExternalEventManager.class);
        SubscribeDispatcher dispatcher = DISPATCHER_CACHE.computeIfAbsent(
                this.getClass(), BaseVerticle::loadDispatcher);
        dispatcher.registerExternal(this, manager);
    }

    /**
     * 通过命名约定获取本 Verticle 的编译期生成 dispatcher（类级别缓存）。
     */
    protected SubscribeDispatcher dispatcher() {
        return DISPATCHER_CACHE.computeIfAbsent(this.getClass(), BaseVerticle::loadDispatcher);
    }

    /**
     * 注册 @Subscribe 标注的事件处理方法（静态路由表优化）
     * 收益：万人在线时，从每个实例独立创建 HashMap + N 个 Lambda 闭包（≈48字节/条目×N实例）
     * 优化为所有实例共享一份静态 Map（≈48字节/条目×1份），实例内存降低至接近 0。
     */
    protected void register() {
        // 1. 广播事件注册（编译期生成，每事件一个独立 consumer）
        registerGeneratedBroadcast();

        // 2. 归并 consumer：本 Verticle 存在内部域时注册单个归并入口 consumer
        Address entry = dispatcher().internalEventAddress();
        if (entry != null) {
            registerInternalEventConsumer(entry);
        }

        // 3. 构建 Address.name() → Address 反向映射缓存（供归并 consumer 从 header 还原事件）
        rebuildAddressNameCache();
    }

    /**
     * 构建/重建 Address.name() → Address 反向映射缓存
     * <p>
     * 从 internalMethodRouteMap 和 externalRouteMap 的 key 集合中收集所有 Address，
     * 以 Address.name() 为 key 构建反向映射，供 dispatchInternalEvent 使用。
     * <p>
     * 使用 ConcurrentHashMap 支持热更时动态追加新地址。
     */
    private void rebuildAddressNameCache() {
        CLASS_ADDRESS_NAME_CACHE.computeIfAbsent(this.getClass(), k -> {
            // 使用 ConcurrentHashMap 支持热更时动态追加
            Map<String, Address> cache = new ConcurrentHashMap<>();
            // 编译期生成的全部事件地址（@Subscribe + @ExternalSubscribe，归并 + 广播）
            for (Address addr : dispatcher().handledAddresses()) {
                cache.put(addr.name(), addr);
            }
            // 热更动态注册的外部路由
            Map<Address, ExternalEventConsumer> extMap = CLASS_EXTERNAL_ROUTE_REGISTRY.get(k);
            if (extMap != null) {
                for (Address addr : extMap.keySet()) {
                    cache.putIfAbsent(addr.name(), addr);
                }
            }
            Map<Address, ExternalEventConsumer> extBroadcastMap = CLASS_EXTERNAL_BROADCAST_REGISTRY.get(k);
            if (extBroadcastMap != null) {
                for (Address addr : extBroadcastMap.keySet()) {
                    cache.putIfAbsent(addr.name(), addr);
                }
            }
            return cache;
        });
    }

    /**
     * 从 Address.name() 字符串还原 Address 枚举实例
     * <p>
     * 通过类级别共享的反向映射缓存进行 O(1) 查找，
     * 支持所有 Address 实现（PlayerEvent、ShareEvent 等）。
     *
     * @param addressName Address 枚举的 name() 字符串
     * @return 对应的 Address 实例，未找到返回 null
     */
    private Address resolveAddress(String addressName) {
        Map<String, Address> cache = CLASS_ADDRESS_NAME_CACHE.get(this.getClass());
        return cache != null ? cache.get(addressName) : null;
    }

    /**
     * 注册本域的归并 consumer（事件归并机制核心）
     * <p>
     * 所有 {@code InternalAddress} 事件通过此单个 consumer 统一接收，
     * 再由编译期生成的 {@code dispatch()} switch 进行 O(1) 路由分发。
     * <p>
     * 直接注册 MessageConsumer 而非通过 registerFunction，
     * 因为 dispatchInternalEvent 需要访问完整的 Message（包含 headers 中的 traceId 和 eventAddress）。
     *
     * @param entry 本域归并入口地址（来自 dispatcher.internalEventAddress()）
     */
    private void registerInternalEventConsumer(Address entry) {
        // 归并入口 + 实例后缀（roleId / sceneId / 空）
        String realAddress = VertxUtil.buildAddress(entry, uniqueAddress());
        String consumerName = MethodUtil.consumerName(this.getClass(), "dispatchInternalEvent");

        MessageConsumerOptions options = new MessageConsumerOptions()
                .setAddress(realAddress).setMaxBufferedMessages(maxBufferedMessages());
        MessageConsumer<Object> mc = vertx.eventBus().consumer(options, event -> {
            long startTime = System.currentTimeMillis();
            try {
                replyResult(event, dispatchInternalEvent(event), realAddress, consumerName, startTime);
            } catch (Throwable tx) {
                log.error("vertx eventbus, ads: {}, consumer: {}, error: {}", realAddress, consumerName, tx);
                event.reply(tx);
                recordMessageCost(realAddress, consumerName, startTime);
            }
        });
    }

    /**
     * 统一回包（doc/54 §5.6）：{@code @Subscribe} 方法契约为同步返回，
     * 返回值直接回包，不再支持 {@link Future} 异步回包。
     * <p>
     * 异步回包曾允许 handler 返回未完成 Future 后立即让出，导致 EventBus consumer
     * 「一次只处理一条消息」的串行保证失效（同一 Actor 的两条消息交叠执行）。
     * 方法返回时本类会 {@link CoroutineLineages#clearTaskLocal()}，未完成的 continuation
     * 会看到已经被清掉的 lineage。锁的释放靠 {@code try-with-resources}，不再由分发器兜底。
     * 需要异步逻辑时：虚拟线程模型用 {@code PmFuture.await()}（挂起整条调用栈，串行不破）；
     * EVENT_LOOP 模型用 {@code lockWriteAsync + compose}。
     * 生成代码与热更注册均已做编译期 / 注册期拦截，此处为运行期兜底防线。
     */
    private void replyResult(Message<?> event, Object rs, String realAddress,
                             String consumerName, long startTime) {
        if (rs instanceof Future) {
            MetricsManager.increment(ActorMetric.SUBSCRIBE_INVALID_ASYNC_RETURN);
            throw new IllegalStateException("@Subscribe/@ExternalSubscribe 必须同步返回（doc/54 §5.6），"
                    + "禁止返回 io.vertx.core.Future：ads=" + realAddress + ", consumer=" + consumerName);
        }
        event.reply(rs, buildOptions());
        recordMessageCost(realAddress, consumerName, startTime);
    }

    /**
     * 慢消息告警（异步回包时统计到 Future 落定，覆盖真实往返耗时）
     */
    private void recordMessageCost(String realAddress, String consumerName, long startTime) {
        long costMills = System.currentTimeMillis() - startTime;
        if (costMills >= NumberUtil.HALF_OF_HUNDRED) {
            log.warn("vertx eventbus, ads: {}, consumer: {}, costMills: {}ms", realAddress, consumerName, costMills);
            MetricsManager.increment(ActorMetric.MESSAGE_SLOW, "address", realAddress);
        }
    }

    /**
     * 统一内部事件分发（三层分发优先级）
     * <p>
     * 分发优先级：
     * <ol>
     *   <li>generatedDispatch() — 编译期生成的静态分发（@Subscribe + @ExternalSubscribe 直接方法调用）</li>
     *   <li>dispatchExternalRoute() — 热更动态注册的外部路由表（CLASS_EXTERNAL_ROUTE_REGISTRY）</li>
     *   <li>dynamicDispatch() — 热更动态新增方法钩子（由热更子类覆盖）</li>
     * </ol>
     * <p>
     * <b>链路传播</b>（见文档 §9.1）：headers 携带 W3C traceparent + traceId（而非消息体），
     * 语义正确（trace 是传输层元数据）。消费侧默认 <b>propagate-only</b>：提取 traceparent
     * 恢复完整 OTel Context 并短暂激活（同步 MDC），处理逻辑内的出站调用（gRPC / EventBus）
     * 自动继承上游链路；结束<b>精确恢复</b>此前 Context 与 MDC，不污染 Actor 线程。
     * {@code observability.tracing-policy.eventbus-span-mode=all} 时每事件再建一个
     * INTERNAL Span（排障用，默认关闭）。
     *
     * @param message EventBus 原始消息（body=payload, headers={eventAddress, traceparent, traceId}）
     * @return 方法执行结果
     */
    protected Object dispatchInternalEvent(Message<Object> message) throws Throwable {
        // 从 headers 提取 eventAddress
        String addressName = message.headers().get(VertxUtil.HEADER_EVENT_ADDRESS);
        Object payload = message.body();

        Address eventAddress = resolveAddress(addressName);
        if (eventAddress == null) {
            log.warn("内部事件地址解析失败, clazz: {}, addressName: {}", this.getClass().getSimpleName(), addressName);
            return null;
        }

        // 恢复上游链路 + MDC：消费逻辑执行期间短暂激活，结束精确恢复（null scope 允许）
        try (Scope _ = activateEventTraceContext(message)) {
            Span span = EVENTBUS_SPAN_ALL ? startEventbusSpan(eventAddress) : null;
            try (Scope spanScope = span != null ? span.makeCurrent() : null) {
                if (spanScope != null) {
                    // Span 的 traceId/spanId 同步到 MDC（对齐日志）
                    OTelInitializer.syncMdcFromContext();
                }
                // 1. 编译期生成的静态分发（@Subscribe + @ExternalSubscribe 统一 switch）
                Object result = generatedDispatch(eventAddress, payload);
                if (result != RouteMiss.MISSING) {
                    return result;
                }

                // 2. 热更动态注册的外部路由（CLASS_EXTERNAL_ROUTE_REGISTRY）
                result = dispatchExternalRoute(eventAddress, payload);
                if (result != RouteMiss.MISSING) {
                    return result;
                }

                // 3. 热更动态新增方法钩子（由热更子类覆盖 dynamicDispatch）
                result = dynamicDispatch(eventAddress, payload);
                if (result != RouteMiss.MISSING) {
                    return result;
                }

                log.warn("内部事件路由未找到, clazz: {}, address: {}", this.getClass().getSimpleName(), eventAddress);
                return null;
            } catch (Throwable t) {
                if (span != null) {
                    span.setStatus(StatusCode.ERROR, t.getMessage());
                    span.recordException(t);
                }
                throw t;
            } finally {
                if (span != null) {
                    span.end();
                }
                // 在链路 scope 恢复之前清掉本条消息写进 Context 的 lineage。
                // 锁句柄由 try-with-resources 释放，这里不再强制关锁。
                CoroutineLineages.clearTaskLocal();
            }
        }
    }

    /**
     * 恢复 EventBus 消息携带的上游链路（W3C traceparent 优先）并短暂激活。
     * <p>
     * 统一经 {@link ContextSnapshot#extract} 提取（traceparent 优先 → 旧 x-trace-id/x-span-id
     * 兜底）；无 W3C 上下文（未启用 SDK / 发送端无活跃链路）时再退 EventBus 域自有的
     * {@code traceId} header 兜底 MDC（仅日志关联）。返回的 Scope close 时精确恢复，
     * 线程复用不残留。
     */
    private Scope activateEventTraceContext(Message<?> message) {
        try {
            ContextSnapshot snapshot = ContextSnapshot.extract(message.headers(), null);
            LockPropagation localRef = LockHeaderCodec.take(message.headers());
            if (localRef != null) {
                snapshot = snapshot.withLock(localRef);
            }
            Scope traceScope = null;
            if (snapshot.hasValidSpan() || snapshot.traceId() != null || snapshot.hasLock()) {
                traceScope = snapshot.activate();
            } else {
                String traceId = message.headers().get(VertxUtil.HEADER_TRACE_ID);
                if (traceId != null && !traceId.isEmpty()) {
                    Map<String, String> previousMdc = ThreadContext.getImmutableContext();
                    MdcUtil.putTraceId(traceId);
                    traceScope = () -> OTelInitializer.restoreMdc(previousMdc);
                }
            }
            if (localRef == null) {
                return traceScope;
            }
            // 回环重入（docs/53 §9.5）：本地引用携带的 scope 身份装回 CoroutineLineages，
            // 进程内 A→A'→A 回环请求同样命中重入快路径（hint→读重入；permit→读写重入）
            AutoCloseable lineageScope = LockContextRuntime.current().activateInboundLineage(localRef);
            Scope trace = traceScope;
            return () -> {
                try {
                    if (lineageScope != null) {
                        lineageScope.close();
                    }
                } catch (Exception closeEx) {
                    // lineage 恢复失败不影响链路恢复
                    log.debug("lock lineage 恢复失败", closeEx);
                } finally {
                    if (trace != null) {
                        trace.close();
                    }
                }
            };
        } catch (Exception e) {
            // 追踪恢复失败不影响业务
            return null;
        }
    }

    /**
     * 创建事件 INTERNAL Span（仅 eventbus-span-mode=all 时调用；parent 为当前激活的链路）
     */
    private Span startEventbusSpan(Address eventAddress) {
        try {
            if (!OTelInitializer.isEnabled()) {
                return null;
            }
            return OTelInitializer.getTracer()
                    .spanBuilder("EventBus/" + eventAddress)
                    .setSpanKind(SpanKind.INTERNAL)
                    .setAttribute("eventbus.address", eventAddress.toString())
                    .setAttribute("eventbus.verticle", this.getClass().getSimpleName())
                    .startSpan();
        } catch (Exception e) {
            // 追踪失败不影响业务
            return null;
        }
    }

    // ==================== 编译期生成 / 热更动态 分发方法 ====================

    /**
     * 编译期生成的静态路由分发（由 SubscribeDispatcher 实现）。
     * <p>
     * 默认实现通过 DISPATCHER_CACHE 查找编译期生成的 SubscribeDispatcher，
     * 找到则委托其 dispatch() 方法（内部是 switch + 直接方法调用）。
     * 未找到则返回 RouteMiss.MISSING，表示无编译期生成的路由。
     *
     * @param eventAddress 事件地址
     * @param payload      消息体
     * @return 方法执行结果，或 RouteMiss.MISSING 表示未命中
     */
    protected Object generatedDispatch(Address eventAddress, Object payload) {
        SubscribeDispatcher dispatcher = DISPATCHER_CACHE.computeIfAbsent(
                this.getClass(), BaseVerticle::loadDispatcher);
        if (dispatcher != NULL_DISPATCHER) {
            return dispatcher.dispatch(this, eventAddress, payload);
        }
        return RouteMiss.MISSING;
    }

    /**
     * 热更动态注册的外部路由分发（查询 CLASS_EXTERNAL_ROUTE_REGISTRY）。
     * <p>
     * 当编译期生成的 dispatch() 未命中时，查询热更动态注册的外部路由表。
     * 热更子类新增的 @ExternalSubscribe 方法通过 {@link HotfixServiceReplacer} 注册到
     * {@link #CLASS_EXTERNAL_ROUTE_REGISTRY}，此方法负责在运行时查找并调用对应的 consumer。
     *
     * @param eventAddress 事件地址
     * @param payload      消息体
     * @return 方法执行结果，或 RouteMiss.MISSING 表示未命中
     */
    protected Object dispatchExternalRoute(Address eventAddress, Object payload) {
        Map<Address, ExternalEventConsumer> extMap = CLASS_EXTERNAL_ROUTE_REGISTRY.get(this.getClass());
        if (extMap == null) {
            return RouteMiss.MISSING;
        }
        ExternalEventConsumer consumer = extMap.get(eventAddress);
        if (consumer == null) {
            return RouteMiss.MISSING;
        }
        try {
            return consumer.invoke(payload);
        } catch (Throwable t) {
            throw new RuntimeException("热更外部路由调用失败: " + eventAddress, t);
        }
    }

    /**
     * 热更动态新增方法的分发入口（由热更子类覆盖）。
     * <p>
     * 默认实现返回 MISSING。热更子类在编译时覆盖此方法，
     * 将新增方法的地址直接写死在 switch/if 链中。
     *
     * @param eventAddress 事件地址
     * @param payload      消息体
     * @return 方法执行结果，或 RouteMiss.MISSING 表示未命中
     */
    protected Object dynamicDispatch(Address eventAddress, Object payload) {
        return RouteMiss.MISSING;
    }

    /**
     * 编译期生成的广播事件注册（由注解处理器覆盖）。
     * <p>
     * 默认通过 DISPATCHER_CACHE 查找编译期生成的 SubscribeDispatcher，
     * 找到则委托其 registerBroadcast() 方法注册所有广播事件。
     * <p>
     * 生成的代码内部会调用 this.register(address, consumerName, this::method)。
     */
    protected void registerGeneratedBroadcast() {
        SubscribeDispatcher dispatcher = DISPATCHER_CACHE.computeIfAbsent(
                this.getClass(), BaseVerticle::loadDispatcher);
        if (dispatcher != NULL_DISPATCHER) {
            dispatcher.registerBroadcast(this);
        }
    }

    /**
     * 通过命名约定加载编译期生成的 SubscribeDispatcher。
     * <p>
     * 约定：{ClassName}$$SubscribeDispatcher
     * 例如：PlayerActor → PlayerActor$$SubscribeDispatcher
     * <p>
     * 这是一次性的 Class.forName() + 构造函数调用，不涉及方法级反射。
     * 加载失败返回 NULL_DISPATCHER 哨兵值，避免重复加载。
     *
     * @param clazz Verticle 的实际 Class
     * @return SubscribeDispatcher 实例，或 NULL_DISPATCHER
     */
    private static SubscribeDispatcher loadDispatcher(Class<?> clazz) {
        String dispatcherClassName = clazz.getName() + "$$SubscribeDispatcher";
        try {
            Class<?> dispatcherClass = Class.forName(dispatcherClassName);
            Object instance = dispatcherClass.getDeclaredConstructor().newInstance();
            if (instance instanceof SubscribeDispatcher dispatcher) {
                log.info("SubscribeDispatcher 加载成功: {}", dispatcherClassName);
                return dispatcher;
            }
            log.warn("SubscribeDispatcher 未实现接口: {}", dispatcherClassName);
        } catch (ClassNotFoundException e) {
            // 正常情况：该类没有编译期生成的 Dispatcher
        } catch (Exception e) {
            log.error("SubscribeDispatcher 加载失败: {}", dispatcherClassName, e);
        }
        return NULL_DISPATCHER;
    }

    /**
     * 静态获取指定 Verticle 类的内部归并入口地址（热更动态注册专用）。
     * <p>
     * 通过命名约定加载该类的编译期生成 dispatcher，取其 {@code internalEventAddress()}。
     * 供 {@link HotfixServiceReplacer} 在为热更新增的「全新动态事件」构造
     * {@code Address.DynamicAddress} 时推导所属域的归并入口。
     *
     * @param verticleClass 目标 Verticle 类
     * @return 该域的归并入口地址；无内部域或无 dispatcher 时返回 null
     */
    public static Address internalEventAddressOf(Class<?> verticleClass) {
        SubscribeDispatcher dispatcher = DISPATCHER_CACHE.computeIfAbsent(
                verticleClass, BaseVerticle::loadDispatcher);
        return dispatcher != NULL_DISPATCHER ? dispatcher.internalEventAddress() : null;
    }


    /**
     * vertx事件总线发送消息, 不返回任何结果
     * 点对点发送事件
     *
     * @param address eventbus地址
     * @param message 请求消息体
     */
    protected void sendEvent(Address address, Object message, String uniqueAddress) {
        VertxUtil.sendEvent(address, message);
    }


    /**
     * 注册消费者
     *
     * @param address  eventbus注册地址
     * @param consumer 接收请求的处理
     * @param <T>      返回的请求结果类型
     */
    public <P, T> void register(Address address,
                                String consumerName,
                                Function<P, T> consumer) {
        String realAddress;
        if (address instanceof InternalAddress) {
            realAddress = VertxUtil.buildAddress(address, uniqueAddress());
        } else {
            realAddress = address.getAddress();
        }
        registerFunction(realAddress, consumerName, consumer);
    }

    /**
     * 注册cast类消费者
     *
     * @param address      消费注册地址
     * @param consumerName 消费者名称
     * @param consumer     消费者
     */
    public <T> void register(Address address,
                             String consumerName,
                             Consumer<T> consumer) {
        String realAddress;
        if (address instanceof InternalAddress) {
            realAddress = VertxUtil.buildAddress(address, uniqueAddress());
        } else {
            realAddress = VertxUtil.buildAddress(address);
        }
        registerConsumer(realAddress, consumerName, consumer);
    }

    /**
     * 注册callback消费者
     *
     * @param address      消费注册地址
     * @param nua          是否需要唯一地址
     * @param consumerName 消费者名称
     * @param consumer     消费者
     */
    public <P, T> void register(String address, boolean nua, String consumerName, Function<P, T> consumer) {
        String realAddress = nua ? VertxUtil.buildAddress(address, uniqueAddress()) : address;
        registerFunction(realAddress, consumerName, consumer);
    }

    /**
     * 注册callback消费者
     *
     * @param realAddress  真实请求地址
     * @param consumerName 消费者名称
     * @param consumer     消费者逻辑
     * @param <P>          逻辑参数泛型
     * @param <T>          返回参数泛型
     */
    private <P, T> void registerFunction(String realAddress,
                                         String consumerName,
                                         Function<P, T> consumer) {
        MessageConsumerOptions options = new MessageConsumerOptions()
                // Vert.x 官方背压：限制 localConsumer 的消息缓冲队列大小，超出自动丢弃
                .setAddress(realAddress).setMaxBufferedMessages(maxBufferedMessages());
        MessageConsumer<P> mc = vertx.eventBus().consumer(options, event -> {
            long startTime = System.currentTimeMillis();
            P msg = event.body();

            // 恢复完整链路上下文（W3C 优先）：业务执行期间激活，结束恢复 MDC
            try (Scope traceScope = restoreTraceContext(event)) {
                try {
                    T rs = consumer.apply(msg);
                    event.reply(rs, buildOptions());
                } catch (Throwable tx) {
                    log.error("vertx eventbus, ads: {}, msg: {}, consumer: {}, error: {}", realAddress, msg,
                            consumerName, tx);
                    event.reply(tx);
                } finally {
                    CoroutineLineages.clearTaskLocal();
                }
            }

            long costMills = System.currentTimeMillis() - startTime;
            // EventBus 消息吞吐/延迟/错误等指标由 vertx-micrometer-metrics 官方包自动采集
            // 此处仅记录业务层慢消息告警
            if (costMills >= NumberUtil.HALF_OF_HUNDRED) {
                log.warn("vertx eventbus, ads: {}, msg: {}, consumer: {}, costMills: {}ms", realAddress, msg,
                        consumerName, costMills);
                MetricsManager.increment(ActorMetric.MESSAGE_SLOW, "address", realAddress);
            }
        });
    }

    /**
     * 注册cast事件消费者
     *
     * @param realAddress 实际地址
     * @param consumer    事件消费者
     * @param <T>         事件消费者返回参数泛型
     */
    private <T> void registerConsumer(String realAddress,
                                      String consumerName,
                                      Consumer<T> consumer) {
        MessageConsumerOptions options = new MessageConsumerOptions()
                // Vert.x 官方背压：限制 localConsumer 的消息缓冲队列大小，超出自动丢弃
                .setAddress(realAddress).setMaxBufferedMessages(maxBufferedMessages());
        MessageConsumer<T> mc = vertx.eventBus().consumer(options, event -> {
            long startTime = System.currentTimeMillis();
            T msg = event.body();

            // 恢复完整链路上下文（W3C 优先）：业务执行期间激活，结束恢复 MDC
            try (Scope traceScope = restoreTraceContext(event)) {
                try {
                    consumer.accept(msg);
                    event.reply(null);
                } catch (Throwable tx) {
                    log.error("vertx eventbus, ads: {}, msg: {}, consumer: {}, error: {}", realAddress, msg, consumerName, tx);
                } finally {
                    CoroutineLineages.clearTaskLocal();
                }
            }

            long costMills = System.currentTimeMillis() - startTime;
            // EventBus 消息吞吐/延迟/错误等指标由 vertx-micrometer-metrics 官方包自动采集
            // 此处仅记录业务层慢消息告警
            if (costMills >= NumberUtil.HALF_OF_HUNDRED) {
                log.warn("vertx eventbus, ads: {}, msg: {}, consumer: {}, costMills: {}ms", realAddress, msg, consumerName, costMills);
                MetricsManager.increment(ActorMetric.MESSAGE_SLOW, "address", realAddress);
            }
        });
    }

    /**
     * 注册cast类消费者
     *
     * @param address      订阅地址
     * @param nua          是否拼接verticle唯一地址
     * @param consumerName 消费者名称
     * @param consumer     事件消费者
     */

    public <T> void register(String address, boolean nua, String consumerName, Consumer<T> consumer) {
        String realAddress = nua ? VertxUtil.buildAddress(address, uniqueAddress()) : address;
        registerConsumer(realAddress, consumerName, consumer);
    }

    /**
     * 特殊的eventbus拼接地址
     *
     * @return 特殊字符串地址
     */
    protected String uniqueAddress() {
        return StringUtils.EMPTY;
    }

    /**
     * 每个 localConsumer 的最大缓冲消息数（Vert.x 官方背压机制）。
     * <p>
     * 当消费者处理速度跟不上生产速度时，Vert.x 会将消息暂存在内部队列中。
     * 队列满后，新到达的消息将被<b>静默丢弃</b>（Vert.x 不提供丢弃回调）。
     * <p>
     * 因为「静默丢弃」不可观测，这个值必须按 Verticle 类型区分而不能一刀切 256：
     * PlayerActor 的上游是单个客户端（网关已限流 30 msg/s），256 足够。
     * <p>
     * 支持按类名外部化配置（无需改代码即可调整）：
     * <pre>
     * vertx.mailbox {
     *   default = 256
     *   MongoDbActor = 8192
     * }
     * </pre>
     * 子类仍可覆盖本方法自定义。
     *
     * @return 最大缓冲消息数
     */
    protected int maxBufferedMessages() {
        return MAILBOX_SIZE_CACHE.computeIfAbsent(this.getClass(), clazz -> {
            int fallback = AppConfig.getInt("vertx.mailbox.default", DEFAULT_MAX_BUFFERED_MESSAGES);
            return AppConfig.getInt("vertx.mailbox." + clazz.getSimpleName(), fallback);
        });
    }

    // ==================== 分布式追踪辅助方法 ====================

    // ==================== 热更路由追加（框架内部使用） ====================

    /**
     * 向指定 Verticle 类追加新的外部路由条目（热更场景专用）
     * <p>
     * 根据 Address.uniqueAddress() 自动区分归并事件和广播事件：
     * <ul>
     *   <li>uniqueAddress=true → 追加到 CLASS_EXTERNAL_ROUTE_REGISTRY，所有实例自动生效</li>
     *   <li>uniqueAddress=false → 追加到 CLASS_EXTERNAL_BROADCAST_REGISTRY，并通过 EventBus 管理指令通知所有在线实例注册独立 consumer</li>
     * </ul>
     * <p>
     * <b>线程安全</b>：
     * <ul>
     *   <li>外部路由表使用 ConcurrentHashMap，支持并发写入</li>
     *   <li>Address 反向映射缓存也使用 ConcurrentHashMap</li>
     *   <li>广播 consumer 注册通过 EventBus 管理指令在 Verticle 自己的线程上执行，不持有实例引用</li>
     * </ul>
     *
     * @param verticleClass Verticle 类型
     * @param consumer      新的外部事件消费者
     */
    public static void appendExternalRoute(Class<?> verticleClass, ExternalEventConsumer consumer) {
        if (consumer == null || CheckNull.isEmpty(consumer.addresses())) {
            return;
        }

        for (Address address : consumer.addresses()) {
            if (address instanceof InternalAddress) {
                // 归并事件：追加到共享路由表，所有实例自动生效
                Map<Address, ExternalEventConsumer> extMap = CLASS_EXTERNAL_ROUTE_REGISTRY
                        .computeIfAbsent(verticleClass, k -> new ConcurrentHashMap<>());
                extMap.putIfAbsent(address, consumer);

                // 同步更新 Address 反向映射缓存
                Map<String, Address> nameCache = CLASS_ADDRESS_NAME_CACHE.get(verticleClass);
                if (nameCache != null) {
                    nameCache.putIfAbsent(address.name(), address);
                }
            } else {
                // 广播事件：追加到广播注册表 + 通过 EventBus 通知所有在线实例注册独立 consumer
                Map<Address, ExternalEventConsumer> broadcastMap = CLASS_EXTERNAL_BROADCAST_REGISTRY
                        .computeIfAbsent(verticleClass, k -> new ConcurrentHashMap<>());
                broadcastMap.putIfAbsent(address, consumer);

                // 通过 EventBus 管理指令通知所有在线实例注册新的广播 consumer
                notifyLiveInstancesRegisterBroadcast(verticleClass, address);
            }
        }
    }

    /**
     * 通过 EventBus publish 通知所有同类 Verticle 实例注册广播 consumer（热更场景专用）
     * <p>
     * 同类 Verticle 的所有实例共享同一个管理地址（mgmt_{simpleName}），
     * 通过 EventBus.publish() 一次性通知所有实例，每个实例在自己的线程上完成 consumer 注册。
     * <p>
     * <b>设计优势</b>：
     * <ul>
     *   <li>不持有任何 Verticle 实例引用，不维护任何实例/地址列表</li>
     *   <li>完全利用 Vert.x EventBus 的 publish 语义（一对多广播）</li>
     *   <li>每个 consumer 在自己的 Verticle Context 上执行，天然线程安全</li>
     *   <li>Verticle undeploy 后 consumer 自动注销，无需手动清理</li>
     * </ul>
     *
     * @param verticleClass Verticle 类型
     * @param address       广播事件地址
     */
    private static void notifyLiveInstancesRegisterBroadcast(Class<?> verticleClass, Address address) {
        String mgmtAddress = MGMT_ADDRESS_PREFIX + verticleClass.getSimpleName();

        // publish 一次性通知所有同类实例
        VertxHolder.vertx.eventBus().publish(mgmtAddress, "",
                new DeliveryOptions()
                        .addHeader(MGMT_HEADER_CMD, MGMT_CMD_REGISTER_BROADCAST)
                        .addHeader(MGMT_HEADER_ADDRESS_NAME, address.name()));

        log.info("热更广播事件注册指令已发送(publish): {}, address: {}", verticleClass.getSimpleName(), address.name());
    }

    /**
     * 从 EventBus 消息中恢复链路上下文（registerFunction / registerConsumer 消费路径）
     * <p>
     * 内部事件的链路恢复由 {@link #dispatchInternalEvent(Message)} 统一处理（propagate-only）。
     * BaseRpcHandler 的 traceId 恢复由 Handler.actionBefore() 处理。
     * <p>
     * 统一恢复完整 OTel Context（W3C traceparent 标准提取，禁止只用 traceId 字符串
     * 重建 SpanContext，见文档 §9.2）：有效上游时 makeCurrent + MDC 同步；
     * 无上游时退 traceId header 兜底 MDC。返回的 Scope 在业务执行完毕后 close
     * （恢复 MDC 快照，线程复用不残留）。
     *
     * @param message EventBus 消息体
     * @return 组合 Scope；无链路信息时返回 null（try-with-resources 允许 null resource）
     */
    private Scope restoreTraceContext(Message<?> message) {
        try {
            if (OTelInitializer.isEnabled()) {
                Context extracted = OTelInitializer.propagator().extract(
                        Context.current(), message.headers(), OTelInitializer.MULTIMAP_GETTER);
                if (Span.fromContext(extracted).getSpanContext().isValid()) {
                    return OTelInitializer.activate(extracted);
                }
            }
            String traceId = message.headers().get(VertxUtil.HEADER_TRACE_ID);
            if (traceId != null && !traceId.isEmpty()) {
                Map<String, String> previousMdc = ThreadContext.getImmutableContext();
                MdcUtil.putTraceId(traceId);
                return () -> OTelInitializer.restoreMdc(previousMdc);
            }
            return null;
        } catch (Exception e) {
            // 追踪恢复失败不影响业务
            return null;
        }
    }

    /**
     * 读取配置文件（移除 Spring Resource 依赖，使用纯 Java）
     *
     * @return Properties
     * @throws IOException IO异常
     */
    protected Properties readProperties(String fileName) throws IOException {
        InputStream stream;
        // 先尝试文件系统路径
        Path filePath = Path.of(fileName);
        if (Files.exists(filePath)) {
            stream = Files.newInputStream(filePath);
        } else {
            // 再尝试 classpath
            stream = Thread.currentThread().getContextClassLoader().getResourceAsStream(fileName);
            if (stream == null) {
                throw new IOException("配置文件未找到: " + fileName);
            }
        }

        try (stream) {
            Properties properties = new Properties();
            properties.load(stream);
            return properties;
        }
    }
}