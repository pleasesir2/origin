package org.playmore.game.domain.logic.playerservice.chat;

import com.google.inject.Singleton;
import com.google.protobuf.ByteString;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.config.AppContext;
import org.playmore.common.chat.ChatNtfCmd;
import org.playmore.common.chat.client.proto.BatchChatMsgNtf;
import org.playmore.common.chat.client.proto.ChatHintNtf;
import org.playmore.common.chat.client.proto.ChatMsg;
import org.playmore.common.chat.client.proto.ChatMsgNtf;
import org.playmore.common.config.AppConfig;
import org.playmore.common.msg.ChannelId;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.ChatMetric;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.proto.BatchGatewayMessage;
import org.playmore.common.transport.proto.ChatBroadcastRq;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.RpcGatewayServiceClient;
import org.playmore.common.transport.proto.ServerType;
import org.playmore.game.domain.db.dao.ServerConfig;
import org.playmore.game.domain.logic.playerservice.PlayerActor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * 聊天频道扇出索引（订阅语义收敛在 game —— 用户裁决：gateway 纯转发零业务）。
 * <p>
 * 四个视图（全部 ConcurrentHashMap，读多写少）：
 * <ul>
 *   <li>{@code ck → Set<ChannelId>}：频道 → 订阅连接（广播扇出目标）</li>
 *   <li>{@code ChannelId → Set<ck>}：连接 → 频道集合（断连/重连清理）</li>
 *   <li>{@code roleId → ChannelId}：玩家 → 当前连接（登录替换旧连接；excludeRole 过滤已随批量合并退役，doc/refactor/46 D3）</li>
 *   <li>{@code gatewayServerId → Set<ChannelId>}：网关离线只扫该网关上的连接</li>
 * </ul>
 * 订阅关系是 PlayerActor 业务状态（联盟/区域）的投影，单写者（登录/入盟路径）本地维护，
 * 零跨进程同步 —— 对比旧方案（gateway 订阅表 + game 跨进程推送）更简单。
 * <p>
 * <b>扇出路径</b>（chat → game → gateway → client，doc/refactor/46 批量合并 + doc/refactor/49）：
 * lane drain 批消费 → reorder buffer（D2：频道内 mid 全序，默认 10ms 窗口）→
 * {@code BatchChatMsgNtf}(6302，批内 mid 严格连续段) → 查索引 → 按 gatewayServerId 分组 →
 * 经<b>通用</b> {@code batchAsyncMessage} DIRECT 路由到各 gateway。
 * <p>
 * <b>doc/refactor/49 新增语义</b>：
 * <ul>
 *   <li><b>D1 拒绝不静默</b>：lane 满 / 停机拒收时按 (ck, broadcastAll) 合并最大 mid 进
 *       {@code hintInbox}（event-loop 写、lane 线程 drain），窗口内下发一条 6303 Hint
 *       （客户端拉历史一次补全整段缺口）。</li>
 *   <li><b>D2 reorder</b>：per-lane per-频道 {@code ChannelState}（expectedMid + TreeMap pending +
 *       deadline）；首见不判缺口、迟到旧 mid 丢弃计数、窗口超时/超限强制下发 + Hint、
 *       LRU 封顶（私聊频道基数极大）。{@code chat.hint-mode.enabled=true}（B4/L3）时 ingest
 *       直接转 Hint（拉模式一行开关）。</li>
 *   <li><b>D3 网关离线</b>：{@link #removeGatewayAndCollect} 只遍历该网关的连接（二级索引），
 *       收集受影响玩家交给 GatewayOfflineNotifier；调用方是进程唯一的 GatewayOfflineHandler。</li>
 *   <li><b>D16 生命周期</b>：线程/gauge 注册从构造器迁到 {@link #startLanes}（幂等），
 *       {@link #stopLanes} 限时 drain + interrupt + join；lane 数 / 容量 / 批上限 / reorder
 *       全部配置化（{@code chat.fanout.*}）；组件未启动时 {@code fanout()} 快速失败计数。</li>
 * </ul>
 *
 * @author playmore
 */
@Singleton
public class ChatFanoutIndex {

    private static final Logger log = LogManager.getLogger(ChatFanoutIndex.class);

    private static final String REJECT_LANE_FULL = "lane_full";
    private static final String REJECT_STOPPED = "stopped";
    private static final String REJECT_NOT_STARTED = "not_started";

    /** DRAINING 阶段 poll 上限（doc/50 §7.3：1~10ms 取中值，短轮询自然醒，不用 interrupt） */
    private static final long DRAIN_POLL_NANOS = 5_000_000L;

    // ======================== 索引（三视图） ========================

    /** 正向：ck → 订阅连接集合 */
    private final ConcurrentHashMap<String, Set<ChannelId>> byRoom = new ConcurrentHashMap<>();

    /** 反向：连接 → 订阅 ck 集合（清理用） */
    private final ConcurrentHashMap<ChannelId, Set<String>> byConn = new ConcurrentHashMap<>();

    /** roleId → 当前连接（登录替换旧连接；excludeRole 过滤已退役，doc/refactor/46 D3） */
    private final ConcurrentHashMap<Long, ChannelId> channelByRole = new ConcurrentHashMap<>();

    /** 连接 → roleId。断线 O(1) 摘 role 映射，避免 channelByRole 全表扫描。 */
    private final ConcurrentHashMap<ChannelId, Long> roleByChannel = new ConcurrentHashMap<>();

    /** gatewayServerId → 当前挂在该网关上的连接。离线清理只扫这一份。 */
    private final ConcurrentHashMap<Integer, Set<ChannelId>> byGateway = new ConcurrentHashMap<>();

    /** 频道 → 按网关冻好的收件人。订阅变化时丢掉，下一次下发重建。 */
    private final ConcurrentHashMap<String, GatewayFanoutPlan> fanoutSnap = new ConcurrentHashMap<>();

    /** 订阅变更序号。快照带上当时的序号，变更插在重建中间时丢掉这份快照。 */
    private final AtomicInteger membershipEpoch = new AtomicInteger();

    // ======================== Lane（D16 生命周期化 + D1 Hint 收件箱 + D2 reorder） ========================

    /** 批内分组键：频道 + 目标模式（Hint 合并粒度） */
    private record HintKey(String ck, boolean broadcastAll) {
    }

    /** 受影响连接（D3：gateway 离线通知用） */
    public record RoleChannel(long roleId, String channelId) {
    }

    /** fanout 任务（入队时间戳用于队列等待时延指标；包私有 = 测试可构造） */
    record FanoutTask(ChatBroadcastRq rq, long enqueueNanos) {
    }

    /**
     * lane 私有状态（无锁：仅该 lane 虚拟线程访问，doc/refactor/49 D2）。
     * <p>
     * {@code channels} accessOrder=true ⇒ 天然 LRU，超过 reorder-max-channels 淘汰最久未用
     * （淘汰前先把 pending 下发，不丢消息）。
     */
    // 包私有 = L1 测试直驱状态机（doc/refactor/49 §8.3：同步确定性，不依赖 lane 线程调度）
    static final class LaneState {
        final LinkedHashMap<String, ChannelState> channels = new LinkedHashMap<>(256, 0.75f, true);
        final Map<HintKey, Long> pendingHints = new HashMap<>();
        long nextHintFlushNanos;
    }

    /** 频道重排状态（D2）：expectedMid=-1 表示首见（不判缺口） */
    static final class ChannelState {
        long expectedMid = -1L;
        final TreeMap<Long, ChatMsg> pending = new TreeMap<>();
        long deadlineNanos;                       // 0 = 当前无缺口
        long lastTouchNanos;
        boolean broadcastAll;
        final WorldPushBudget worldBudget = new WorldPushBudget();
    }

    /** Lane 配置（doc/refactor/49 D16：全部来自 chat.fanout.*，启动期快照） */
    public record LaneConfig(int lanes, int capacity, int maxBatch,
                             boolean reorderEnabled, long reorderWindowNanos,
                             int reorderMaxPending, int reorderMaxChannels,
                             long hintFlushNanos, long drainTimeoutMs) {

        /** drain-timeout-ms 合法范围（doc/50 §7.4：启动期校验，不能成为死参数） */
        public static final long DRAIN_TIMEOUT_MIN_MS = 100L;
        public static final long DRAIN_TIMEOUT_MAX_MS = 30_000L;

        public static LaneConfig fromAppConfig() {
            int lanes = AppConfig.getInt("chat.fanout.lanes", 16);
            if (Integer.bitCount(lanes) != 1 || lanes < 1 || lanes > 256) {
                log.warn("[chat-fanout] chat.fanout.lanes={} 非法（须 2 的幂且 ∈[1,256]），回退 16", lanes);
                lanes = 16;
            }
            long drainMs = AppConfig.getLong("chat.fanout.drain-timeout-ms", 2000L);
            if (drainMs < DRAIN_TIMEOUT_MIN_MS || drainMs > DRAIN_TIMEOUT_MAX_MS) {
                log.warn("[chat-fanout] chat.fanout.drain-timeout-ms={} 非法（须 ∈[{},{}]），回退 2000",
                        drainMs, DRAIN_TIMEOUT_MIN_MS, DRAIN_TIMEOUT_MAX_MS);
                drainMs = 2000L;
            }
            return new LaneConfig(lanes,
                    AppConfig.getInt("chat.fanout.lane-capacity", 512),
                    AppConfig.getInt("chat.fanout.max-batch", 64),
                    AppConfig.getBoolean("chat.fanout.reorder.enabled", true),
                    TimeUnit.MILLISECONDS.toNanos(AppConfig.getLong("chat.fanout.reorder.window-ms", 10L)),
                    AppConfig.getInt("chat.fanout.reorder.max-pending", 64),
                    AppConfig.getInt("chat.fanout.reorder.max-channels", 4096),
                    TimeUnit.MILLISECONDS.toNanos(AppConfig.getLong("chat.fanout.hint-flush-ms", 100L)),
                    drainMs);
        }
    }

    /**
     * 生命周期状态机（doc/50 §7.1）：不再用一个 accepting 布尔同时表达
     * 「未启动 / 接收中 / 排空中 / 强停」。
     * <pre>STOPPED → ACCEPTING → DRAINING → STOPPED
     *                        ↘ FORCE_STOP → STOPPED</pre>
     * volatile 读驱动 fanout 热路径与 lane 主循环，不加全局锁。
     */
    private enum Lifecycle {
        STOPPED, ACCEPTING, DRAINING, FORCE_STOP
    }

    private volatile LaneConfig cfg = LaneConfig.fromAppConfig();
    private volatile BlockingQueue<FanoutTask>[] lanes;
    /** 跨线程 Hint 收件箱：每 lane 一个（event-loop 写、lane 线程 drain，doc/refactor/49 D1） */
    private volatile ConcurrentHashMap<HintKey, Long>[] hintInbox;
    private volatile Thread[] laneThreads;
    private volatile Lifecycle state = Lifecycle.STOPPED;
    /**
     * fanout 入口在途计数（doc/50 §7.2）：消除「调用方读到 ACCEPTING、stop 随后切换、
     * 调用方最后才 offer」的竞态——stop 先切 DRAINING 再等它归零，
     * 切换点之前被接受的任务都有明确归属。
     */
    private final AtomicInteger ingressInFlight = new AtomicInteger();

    /** 队列深度观测（gauge：全 Lane 深度之和） */
    private final AtomicLong queueDepth = new AtomicLong();
    /** reorder 缓冲中消息数（gauge，D2） */
    private final AtomicLong reorderBuffered = new AtomicLong();

    private volatile RpcGatewayServiceClient gatewayService;

    ChatFanoutIndex() {
        // D16：线程启动与 gauge 注册迁到 startLanes（ChatFanoutComponent 生命周期驱动）
    }

    // ======================== Lane 生命周期（D16；doc/50 §7 限时 drain 状态机） ========================

    /**
     * 启动 Lane（幂等；测试可反复启停）。
     * <p>
     * <b>启动顺序（doc/50 §7.6）</b>：先完成数组初始化并把状态置为 ACCEPTING，再启动线程——
     * 反过来会让新循环在空队列时立即退出（laneLoop 读到非 ACCEPTING 即返回）。
     * <b>强停保护（§7.5）</b>：FORCE_STOP 后仍有线程存活时拒绝重启（防同一对象上两组 lane）。
     */
    @SuppressWarnings("unchecked")
    public synchronized void startLanes(LaneConfig config) {
        if (state != Lifecycle.STOPPED) {
            return;
        }
        Thread[] ghosts = laneThreads;
        if (ghosts != null) {
            for (Thread t : ghosts) {
                if (t != null && t.isAlive()) {
                    log.error("[chat-fanout] 上次强停后 lane 线程仍存活: {}（拒绝重启，防双组 lane；"
                            + "请先排查该线程为何未退出）", t);
                    return;
                }
            }
        }
        this.cfg = config;
        this.lanes = new BlockingQueue[config.lanes()];
        this.hintInbox = new ConcurrentHashMap[config.lanes()];
        this.laneThreads = new Thread[config.lanes()];
        for (int i = 0; i < config.lanes(); i++) {
            lanes[i] = new ArrayBlockingQueue<>(config.capacity());
            hintInbox[i] = new ConcurrentHashMap<>();
        }
        state = Lifecycle.ACCEPTING;                    // 先置状态，再启动线程（§7.6）
        for (int i = 0; i < config.lanes(); i++) {
            final int idx = i;
            laneThreads[i] = Thread.ofVirtual().name("chat-fanout-lane-" + i).start(() -> laneLoop(idx));
        }
        MetricsManager.gauge(ChatMetric.FANOUT_QUEUE_DEPTH, queueDepth, AtomicLong::get);
        MetricsManager.gauge(ChatMetric.FANOUT_REORDER_BUFFERED, reorderBuffered, AtomicLong::get);
        MetricsManager.gauge(ChatMetric.FANOUT_LANE_ALIVE, this, ChatFanoutIndex::aliveLaneCount);
    }

    /**
     * 停止接收（此后 fanout 转 Hint；排空由 stopLanes 负责）。
     * 状态切 DRAINING：lane 进入「短轮询 + 强制下发」排空模式（doc/50 §7.1）。
     */
    public void stopAccepting() {
        state = Lifecycle.DRAINING;
    }

    /**
     * 停机：关接收边界 → 等 ingress 归零 → 全局 deadline 限时 drain → 超时才强停。
     * <p>
     * <b>doc/50 §7.4 deadline 算法</b>（取代旧版「发现积压即记 timeout 并立即 interrupt」）：
     * <ul>
     *   <li>deadline 全局唯一（{@code cfg.drainTimeoutMs()}），所有线程共享，不是每线程各等固定值；</li>
     *   <li>deadline 内目标 = 「全部已接受任务都发送」（队列 + reorder buffer + hint inbox 排空），
     *       lane 在 DRAINING 下短轮询消费、reorder 立即下发不等缺口窗口、hint 一并 drain；</li>
     *   <li>全部退出且计数归零 → 正常完成，<b>不</b>记 FANOUT_DRAIN_TIMEOUT；</li>
     *   <li>超时 → 记一次 timeout（每次 stop 至多 +1，§7.5）+ 按类记录丢弃量（FANOUT_DRAIN_DROPPED）
     *       → FORCE_STOP interrupt → 全局 cleanupGrace（200ms）bounded join → 准确扣减残留计数；</li>
     *   <li>interrupt 后仍有线程存活 → 保留线程引用并 ERROR，禁止静默重启出两组 lane。</li>
     * </ul>
     */
    public synchronized void stopLanes() {
        Thread[] ts = laneThreads;
        if (ts == null || state == Lifecycle.STOPPED) {
            return;                                     // 幂等：未启动 / 已停
        }
        // 1) 关接收边界；等 ingress 归零（有界，防调用方悬挂）——切换点之前的任务都有归属（§7.2）
        state = Lifecycle.DRAINING;
        long ingressDeadline = System.nanoTime()
                + TimeUnit.MILLISECONDS.toNanos(Math.min(cfg.drainTimeoutMs(), 500L));
        while (ingressInFlight.get() > 0 && System.nanoTime() < ingressDeadline) {
            LockSupport.parkNanos(1_000_000L);
        }

        // 2) 全局 deadline 轮询（所有 lane 共享；lane 在 DRAINING 下 ≤10ms 自然醒，无需 interrupt）
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(cfg.drainTimeoutMs());
        boolean allExited = false;
        while (true) {
            if (aliveCount(ts) == 0) {
                allExited = true;
                break;
            }
            if (System.nanoTime() >= deadline) {
                break;
            }
            LockSupport.parkNanos(2_000_000L);
        }

        // 3) 结果分支
        long droppedQueue = Math.max(0, queueDepth.get());
        long droppedReorder = Math.max(0, reorderBuffered.get());
        if (allExited && droppedQueue == 0 && droppedReorder == 0) {
            log.info("[chat-fanout] Lane 排空完成（drain {}ms 内全部发送）", cfg.drainTimeoutMs());
        } else {
            // 超时（或残留计数非零）：每次 stop 至多记一次 timeout（§7.5）
            MetricsManager.increment(ChatMetric.FANOUT_DRAIN_TIMEOUT);
            long droppedHints = 0;
            ConcurrentHashMap<HintKey, Long>[] inboxes = hintInbox;
            if (inboxes != null) {
                for (ConcurrentHashMap<HintKey, Long> inbox : inboxes) {
                    if (inbox != null) {
                        droppedHints += inbox.size();
                    }
                }
            }
            MetricsManager.increment(ChatMetric.FANOUT_DRAIN_DROPPED, droppedQueue, "kind", "queue");
            MetricsManager.increment(ChatMetric.FANOUT_DRAIN_DROPPED, droppedReorder, "kind", "reorder");
            MetricsManager.increment(ChatMetric.FANOUT_DRAIN_DROPPED, droppedHints, "kind", "hint");
            log.warn("[chat-fanout] drain 超时（deadline={}ms, exited={}）: 残留 queue={}, reorder={}, hint={}"
                            + "（强停丢弃，客户端可拉历史补齐）",
                    cfg.drainTimeoutMs(), allExited, droppedQueue, droppedReorder, droppedHints);
            // FORCE_STOP：interrupt 幸存线程 + 全局 cleanupGrace bounded join（不是每线程 200ms 叠加）
            state = Lifecycle.FORCE_STOP;
            for (Thread t : ts) {
                t.interrupt();
            }
            long graceDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200L);
            while (System.nanoTime() < graceDeadline && aliveCount(ts) > 0) {
                LockSupport.parkNanos(1_000_000L);
            }
            for (Thread t : ts) {
                if (t != null && t.isAlive()) {
                    log.error("[chat-fanout] lane 线程强停后仍存活: {}（本对象已不可重启；"
                            + "禁止在同一对象上静默重启出两组 lane）", t);
                }
            }
            // 丢弃并准确扣减残留计数（§7.4）
            queueDepth.addAndGet(-droppedQueue);
            reorderBuffered.addAndGet(-droppedReorder);
        }
        state = Lifecycle.STOPPED;
        laneThreads = null;
        log.info("[chat-fanout] Lane 已全部停止");
    }

    private static int aliveCount(Thread[] ts) {
        int alive = 0;
        for (Thread t : ts) {
            if (t != null && t.isAlive()) {
                alive++;
            }
        }
        return alive;
    }

    /** 存活 lane 线程数（gauge：应恒等于 lanes 配置，D16） */
    public int aliveLaneCount() {
        Thread[] ts = laneThreads;
        if (ts == null) {
            return 0;
        }
        int alive = 0;
        for (Thread t : ts) {
            if (t.isAlive()) {
                alive++;
            }
        }
        return alive;
    }

    /** 当前配置（观测 / 日志用） */
    public LaneConfig laneConfig() {
        return cfg;
    }

    /** 测试注入自定义配置（绕开 AppConfig；生产代码不得调用） */
    void configForTest(LaneConfig config) {
        this.cfg = config;
    }

    /**
     * 测试专用初始化：只建队列与 Hint 收件箱，<b>不启动</b> lane 线程
     * （fanout 投递 / flushHints 由测试手动驱动，同步确定性）。
     */
    @SuppressWarnings("unchecked")
    void startLanesForTest() {
        this.lanes = new BlockingQueue[cfg.lanes()];
        this.hintInbox = new ConcurrentHashMap[cfg.lanes()];
        for (int i = 0; i < cfg.lanes(); i++) {
            lanes[i] = new ArrayBlockingQueue<>(cfg.capacity());
            hintInbox[i] = new ConcurrentHashMap<>();
        }
        this.state = Lifecycle.ACCEPTING;
    }

    private RpcGatewayServiceClient gateway() {
        RpcGatewayServiceClient svc = gatewayService;
        if (svc == null) {
            synchronized (this) {
                if (gatewayService == null) {
                    gatewayService = AppContext.getBean(RpcGatewayServiceClient.class);
                }
                svc = gatewayService;
            }
        }
        return svc;
    }

    // ==================== 索引维护 ====================

    /**
     * 登录全量注册（RoleLoginHandler 调用）：世界 + 系统 + 联盟（如有）。
     * <p>
     * 先清同 roleId 旧连接（断线重连 / 顶号后 channelId 已变，旧条目变废），
     * 再全量写入本次订阅集合。
     */
    public void registerOnLogin(PlayerActor actor) {
        try {
            if (actor.getAccount() == null || actor.getAccount().getChannelId() == null) {
                return;
            }
            int zoneId = AppContext.getBean(ServerConfig.class).getServerId();
            List<String> cks = new ArrayList<>(4);
            cks.add(ChatChannelKeys.world(zoneId));
            cks.add(ChatChannelKeys.system(zoneId));
            long allianceId = 0L; // 联盟业务接入后从 actor 填充（ChatSendHandler 同款占位）
            if (allianceId > 0L) {
                cks.add(ChatChannelKeys.alliance(allianceId));
            }
            replaceAll(actor.getRoleId(), actor.getAccount().getChannelId(), cks);
        } catch (Exception e) {
            log.warn("[chat-fanout] 登录注册失败 roleId={}", actor.getRoleId(), e);
        }
    }

    /**
     * 增量订阅更新（入盟 / 退盟时调用）。
     */
    public void updateSubscribe(long roleId, ChannelId channelId,
                                List<String> subscribe, List<String> unsubscribe) {
        if (channelId == null) {
            return;
        }
        bindRoleChannel(roleId, channelId);
        for (String ck : subscribe) {
            invalidateFanout(ck);
            byRoom.computeIfAbsent(ck, k -> ConcurrentHashMap.newKeySet()).add(channelId);
            byConn.computeIfAbsent(channelId, k -> ConcurrentHashMap.newKeySet()).add(ck);
        }
        for (String ck : unsubscribe) {
            invalidateFanout(ck);
            Set<ChannelId> conns = byRoom.get(ck);
            if (conns != null) {
                conns.remove(channelId);
                if (conns.isEmpty()) {
                    byRoom.remove(ck, conns);
                }
            }
            Set<String> rooms = byConn.get(channelId);
            if (rooms != null) {
                rooms.remove(ck);
            }
        }
    }

    /** 全量替换（登录）：先清旧连接的订阅，再写入新集合 */
    private void replaceAll(long roleId, ChannelId channelId, List<String> cks) {
        ChannelId previous = bindRoleChannel(roleId, channelId);
        if (previous != null && !previous.equals(channelId)) {
            removeChannel(previous);
        }
        // 清掉本连接的旧订阅（重连同 gateway 场景 channelId 不变但集合可能变）
        removeChannel(channelId);
        trackGateway(channelId);
        for (String ck : cks) {
            invalidateFanout(ck);
            byRoom.computeIfAbsent(ck, _ -> ConcurrentHashMap.newKeySet()).add(channelId);
            byConn.computeIfAbsent(channelId, _ -> ConcurrentHashMap.newKeySet()).add(ck);
        }
    }

    private void invalidateFanout(String ck) {
        membershipEpoch.incrementAndGet();
        if (ck != null) {
            fanoutSnap.remove(ck);
        }
    }

    /** 连接移除：清反向集合与正向引用（下线钩子 / 重连替换时调用） */
    public void removeChannel(ChannelId channelId) {
        if (channelId == null) {
            return;
        }
        untrackGateway(channelId);
        Set<String> rooms = byConn.remove(channelId);
        if (rooms == null) {
            return;
        }
        for (String ck : rooms) {
            invalidateFanout(ck);
            Set<ChannelId> conns = byRoom.get(ck);
            if (conns != null) {
                conns.remove(channelId);
                if (conns.isEmpty()) {
                    byRoom.remove(ck, conns);
                }
            }
        }
    }

    /**
     * 条件移除（顶号安全）：仅当该连接<b>仍是</b>玩家当前连接时才清理——
     * 顶号竞态下新连接已注册，旧连接的迟到清理不得误删新条目。
     */
    public void removeChannelIfCurrent(long roleId, ChannelId channelId) {
        if (channelId != null && channelId.equals(channelByRole.get(roleId))) {
            channelByRole.remove(roleId, channelId);
            roleByChannel.remove(channelId, roleId);
            removeChannel(channelId);
        }
    }

    /** @return 替换前的连接；相同连接重复绑定返回原值 */
    private ChannelId bindRoleChannel(long roleId, ChannelId channelId) {
        ChannelId previous = channelByRole.put(roleId, channelId);
        if (previous != null && !previous.equals(channelId)) {
            roleByChannel.remove(previous, roleId);
        }
        roleByChannel.put(channelId, roleId);
        trackGateway(channelId);
        return previous;
    }

    private void trackGateway(ChannelId channelId) {
        if (channelId == null || channelId.gatewayServerId() <= 0) {
            return;
        }
        byGateway.computeIfAbsent(channelId.gatewayServerId(), key -> ConcurrentHashMap.newKeySet())
                .add(channelId);
    }

    private void untrackGateway(ChannelId channelId) {
        if (channelId == null) {
            return;
        }
        Set<ChannelId> channels = byGateway.get(channelId.gatewayServerId());
        if (channels == null) {
            return;
        }
        channels.remove(channelId);
        if (channels.isEmpty()) {
            byGateway.remove(channelId.gatewayServerId(), channels);
        }
    }

    /**
     * 断连清理（不依赖 PlayerActor 是否还在内存）。
     * <p>
     * 该连接不再是合法扇出目标：始终从房间索引摘掉；{@code channelByRole} 仅当仍指向
     * 本连接时才删（顶号后新连接已 {@link #replaceAll}，旧连接的迟到断连不得误删新条目）。
     */
    public void removeOnDisconnect(ChannelId channelId) {
        if (channelId == null || channelId.channelId() == null || channelId.channelId().isEmpty()) {
            return;
        }
        removeChannel(channelId);
        Long roleId = roleByChannel.remove(channelId);
        if (roleId != null) {
            channelByRole.remove(roleId, channelId);
        }
    }

    /** 测试/诊断：连接是否仍在房间索引中。 */
    boolean hasConn(ChannelId channelId) {
        return channelId != null && byConn.containsKey(channelId);
    }

    /** 测试/诊断：roleId 是否仍映射到该连接。 */
    boolean hasRoleChannel(long roleId, ChannelId channelId) {
        return channelId != null && channelId.equals(channelByRole.get(roleId));
    }

    /**
     * gateway 整体离线：只遍历该网关上的连接，清索引并收集受影响玩家。
     * <p>
     * 调用方是进程唯一的 GatewayOfflineHandler。清理后把 victims 交给
     * GatewayOfflineNotifier 分片通知（复用 CLIENT_DISCONNECT 下线链路）。
     * <p>
     * <b>顶号安全</b>：只移除「当前连接在该 gateway」的条目——玩家在 gw#1 有新连接时，
     * gw#2 的离线不会误下线该玩家（channelByRole 里已是 gw#1 连接，不匹配 gw#2）。
     */
    public List<RoleChannel> removeGatewayAndCollect(int gatewayServerId) {
        if (gatewayServerId <= 0) {
            return List.of();
        }
        Set<ChannelId> channels = byGateway.remove(gatewayServerId);
        if (channels == null || channels.isEmpty()) {
            return List.of();
        }
        List<RoleChannel> victims = new ArrayList<>(channels.size());
        for (ChannelId channel : channels) {
            Long roleId = roleByChannel.remove(channel);
            if (roleId != null && channelByRole.remove(roleId, channel)) {
                victims.add(new RoleChannel(roleId, channel.channelId()));
            }
            removeChannel(channel);
        }
        MetricsManager.increment(ChatMetric.FANOUT_GATEWAY_CLEANED, victims.size());
        log.info("[chat-fanout] gateway {} 离线清理: 移除在线条目 {} 个", gatewayServerId, victims.size());
        return victims;
    }

    /** @deprecated doc/refactor/49 D3：改由 {@link #removeGatewayAndCollect(int)}（GatewayOfflineHandler 调用）；一个迭代后删除 */
    @Deprecated
    public void removeGateway(int gatewayServerId) {
        removeGatewayAndCollect(gatewayServerId);
    }

    // ==================== 扇出执行 ====================

    /**
     * 聊天广播扇出（chat 经 RpcGameService.ChatBroadcast 调入，gRPC server eventloop 线程）。
     * <p>
     * <b>线程模型（有界 Lane 分片）</b>：{@code hash(ck) & (LANE-1)} 条有界队列 + 每条一个
     * 虚拟线程消费者——同频道恒定路由到同一 Lane（串行保证 mid 单调的消息到达顺序）；
     * 不同频道并行；eventloop 上仅一次入队（纳秒级）。
     * <p>
     * <b>D1 拒绝不静默</b>：lane 满 / 停止接收时按 (ck, broadcastAll) 合并最大 mid 进
     * hintInbox，lane 线程在 hint-flush 窗口内下发 6303（客户端一次 history 补全整段缺口）。
     */
    public void fanout(ChatBroadcastRq rq) {
        BlockingQueue<FanoutTask>[] ls = lanes;
        if (ls == null) {                       // 组件未启动（配置漏登记）：快速失败，不 NPE
            MetricsManager.increment(ChatMetric.FANOUT_REJECTED, "reason", REJECT_NOT_STARTED);
            return;
        }
        if (state != Lifecycle.ACCEPTING) {     // 单 volatile 读（热路径不加锁）
            rejectAndHint(rq, laneOf(rq.getCk()), REJECT_STOPPED);
            return;
        }
        // 接收边界（doc/50 §7.2）：消除「读到 ACCEPTING → stop 切换 → 最后才 offer」竞态——
        // stop 先切 DRAINING 再等 ingressInFlight==0，切换点之前被接受的任务都有明确归属
        ingressInFlight.incrementAndGet();
        try {
            if (state != Lifecycle.ACCEPTING) { // 二次检查：切换后不再向即将退出的 lane 写入
                rejectAndHint(rq, laneOf(rq.getCk()), REJECT_STOPPED);
                return;
            }
            int laneIdx = laneOf(rq.getCk());
            if (ls[laneIdx].offer(new FanoutTask(rq, System.nanoTime()))) {
                queueDepth.incrementAndGet();
            } else {
                rejectAndHint(rq, laneIdx, REJECT_LANE_FULL);
            }
        } finally {
            ingressInFlight.decrementAndGet();
        }
    }

    private int laneOf(String ck) {
        return (ck.hashCode() & 0x7fffffff) & (cfg.lanes() - 1);
    }

    /**
     * 丢弃广播但保证客户端可自愈（docs/refactor/49 D1）：
     * 按 (ck, broadcastAll) 合并记录最大 mid，由 lane 线程在 hint-flush 窗口内下发一条 6303。
     * 合并语义 = 同频道连续丢 N 条只发 1 条 Hint（客户端一次 history 补全整段缺口）。
     */
    private void rejectAndHint(ChatBroadcastRq rq, int laneIdx, String reason) {
        MetricsManager.increment(ChatMetric.FANOUT_REJECTED, "reason", reason);
        long mid = rq.getMid() > 0 ? rq.getMid() : parseMidFromBody(rq);   // 兼容老 chat（无 mid 字段）
        if (mid > 0) {
            hintInbox[laneIdx].merge(new HintKey(rq.getCk(), rq.getBroadcastAll()), mid, Math::max);
        }
        log.warn("[chat-fanout] 丢弃广播（{}）ck={}, mid={}, msgId={}", reason, rq.getCk(), mid, rq.getMsgId());
    }

    /** 从 body 解析 mid（老 chat 未设 mid 字段时的兜底；解析失败返回 0） */
    private long parseMidFromBody(ChatBroadcastRq rq) {
        try {
            return ChatMsgNtf.parseFrom(rq.getBody()).getMsg().getMid();
        } catch (Exception e) {
            return 0L;
        }
    }

    // ==================== Lane 主循环（D2 reorder + D1 Hint flush） ====================

    /**
     * Lane 消费循环（虚拟线程；仅本线程访问 LaneState，无锁）。
     * <p>
     * <b>ACCEPTING</b>：每轮 poll(min(缺口deadline, hint flush)) → drainTo → ingest →
     * emitReady → flushExpired → flushHints → evictIdle（doc/refactor/49 §4.2）。
     * <p>
     * <b>DRAINING（doc/50 §7.3）</b>：poll 上限缩短到 5ms 短轮询；持续 poll + drainTo +
     * ingest + reorder 立即下发（不等缺口窗口）+ hint 立即 drain 发送；所属队列排空且
     * {@code ingressInFlight==0} 后正常退出（退出前 finalDrain 兜底）。DRAINING 阶段
     * <b>不使用 interrupt 唤醒</b>（interrupt 专属 FORCE_STOP 强停语义）。
     */
    private void laneLoop(int idx) {
        final LaneState st = new LaneState();
        final List<FanoutTask> batch = new ArrayList<>(cfg.maxBatch());
        while (true) {
            final Lifecycle s = state;
            if (s == Lifecycle.STOPPED) {
                break;                                  // 启动顺序竞态保护（§7.6：先置状态再启线程）
            }
            try {
                long now = System.nanoTime();
                boolean draining = s == Lifecycle.DRAINING || s == Lifecycle.FORCE_STOP;
                long waitNanos = draining
                        ? DRAIN_POLL_NANOS             // 5ms 短轮询（§7.3：1~10ms）
                        : computeWait(st, now);        // min(缺口 deadline, hint flush) - now
                FanoutTask first = waitNanos <= 0
                        ? lanes[idx].poll()
                        : lanes[idx].poll(waitNanos, TimeUnit.NANOSECONDS);
                if (first != null) {
                    batch.add(first);
                    lanes[idx].drainTo(batch, cfg.maxBatch() - 1);
                    queueDepth.addAndGet(-batch.size());
                    MetricsManager.record(ChatMetric.FANOUT_QUEUE_WAIT,
                            Duration.ofNanos(System.nanoTime() - batch.getFirst().enqueueNanos()));
                    ingest(st, batch);
                    batch.clear();
                }
                now = System.nanoTime();
                if (draining) {
                    // 排空模式：reorder 立即下发（不等窗口）+ hint 立即 drain 发送（§7.3）
                    forceFlush(st, now);
                    drainHints(idx, st);
                    emitHints(st);
                    if (lanes[idx].isEmpty() && ingressInFlight.get() == 0) {
                        break;                          // 队列排空 + 无在途入口 → 正常退出
                    }
                } else {
                    emitReady(st, now);
                    flushExpired(st, now);
                    flushHints(idx, st, now);
                    evictIdle(st, now);
                }
            } catch (InterruptedException e) {
                // interrupt = FORCE_STOP 强停信号（DRAINING 阶段不用 interrupt 唤醒，§7.3）
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("[chat-fanout] lane={} 循环异常", idx, e);
                if (state == Lifecycle.FORCE_STOP) {
                    break;
                }
            }
        }
        finalDrain(idx, st);    // 停机：buffer 尽力下发 + hint 收件箱 drain 发送（不静默丢，§7.3）
    }

    /** DRAINING 排空轮次的消息处理：reorder pending 立即全发（不等缺口窗口），并补 Hint */
    private void forceFlush(LaneState st, long now) {
        for (var entry : st.channels.entrySet()) {
            ChannelState cs = entry.getValue();
            if (cs.pending.isEmpty()) {
                continue;
            }
            List<ChatMsg> out = new ArrayList<>(cs.pending.values());
            reorderBuffered.addAndGet(-cs.pending.size());
            long maxMid = cs.pending.lastKey();
            cs.pending.clear();
            cs.deadlineNanos = 0;
            cs.expectedMid = maxMid + 1;
            emit(st, entry.getKey(), cs, out, now);
            st.pendingHints.merge(new HintKey(entry.getKey(), cs.broadcastAll), maxMid, Math::max);
        }
    }

    /** 等待时长：min(最近缺口 deadline, 下次 hint flush) - now（≤0 表示立即处理） */
    private long computeWait(LaneState st, long now) {
        long nearestDeadline = Long.MAX_VALUE;
        for (ChannelState cs : st.channels.values()) {
            if (cs.deadlineNanos != 0) {
                nearestDeadline = Math.min(nearestDeadline, cs.deadlineNanos);
            }
        }
        long nextFlush = st.nextHintFlushNanos == 0 ? now + cfg.hintFlushNanos() : st.nextHintFlushNanos;
        long earliest = Math.min(nearestDeadline, nextFlush);
        return earliest == Long.MAX_VALUE ? 50_000_000L : earliest - now;   // 无事件最多 50ms 醒一次
    }

    /** 消息入 reorder buffer（6301）；非 6301 防御路径原样单发；L3 拉模式直接转 Hint（B4） */
    void ingest(LaneState st, List<FanoutTask> tasks) {
        boolean hintMode = AppConfig.getBoolean("chat.hint-mode.enabled", false);   // B4：L3 降级
        for (FanoutTask t : tasks) {
            ChatBroadcastRq rq = t.rq();
            if (rq.getCmdId() != ChatNtfCmd.CHAT_MSG_NTF) {
                // 防御路径：非 6301 原样单发（当前 chat 侧只发 6301）
                fanoutToGateways(rq.getCk(), rq.getBroadcastAll(), rq.getCmdId(), rq.getBody(), rq.getMsgId());
                continue;
            }
            ChatMsg msg;
            try {
                msg = ChatMsgNtf.parseFrom(rq.getBody()).getMsg();
            } catch (Exception e) {
                log.warn("[chat-fanout] body 解析失败跳过 ck={}, msgId={}", rq.getCk(), rq.getMsgId(), e);
                continue;
            }
            if (hintMode) {
                st.pendingHints.merge(new HintKey(rq.getCk(), rq.getBroadcastAll()), msg.getMid(), Math::max);
                continue;
            }
            ChannelState cs = st.channels.computeIfAbsent(rq.getCk(), k -> new ChannelState());
            cs.broadcastAll = rq.getBroadcastAll();
            cs.lastTouchNanos = t.enqueueNanos();
            if (cfg.reorderEnabled() && cs.expectedMid >= 0 && msg.getMid() < cs.expectedMid) {
                MetricsManager.increment(ChatMetric.FANOUT_DUPLICATE);      // 迟到旧 mid：丢弃
                continue;
            }
            cs.pending.put(msg.getMid(), msg);
            reorderBuffered.incrementAndGet();
        }
    }

    /** 连续段下发：从 expectedMid 起把 pending 里连续的 mid 一次成帧（D2） */
    void emitReady(LaneState st, long now) {
        for (var entry : st.channels.entrySet()) {
            ChannelState cs = entry.getValue();
            if (cs.pending.isEmpty()) {
                continue;
            }
            if (cs.expectedMid < 0) {
                cs.expectedMid = cs.pending.firstKey();          // 首见：以最小 mid 起步（登录不把历史当缺口）
            }
            if (!cfg.reorderEnabled()) {                         // 关闭重排 = 旧行为（立即全发）
                List<ChatMsg> all = new ArrayList<>(cs.pending.values());
                reorderBuffered.addAndGet(-cs.pending.size());
                cs.expectedMid = cs.pending.lastKey() + 1;
                cs.pending.clear();
                emit(st, entry.getKey(), cs, all, now);
                continue;
            }
            List<ChatMsg> out = new ArrayList<>();
            while (!cs.pending.isEmpty() && cs.pending.firstKey() <= cs.expectedMid) {
                var e = cs.pending.pollFirstEntry();
                reorderBuffered.decrementAndGet();
                if (e.getKey() < cs.expectedMid) {
                    MetricsManager.increment(ChatMetric.FANOUT_DUPLICATE);
                    continue;
                }
                out.add(e.getValue());
                cs.expectedMid = e.getKey() + 1;
            }
            if (!out.isEmpty()) {
                emit(st, entry.getKey(), cs, out, now);
            }
            // 仍有 pending ⇒ 有缺口：首次发现时起算 deadline（不因新消息重置，防缺口被无限拖延）
            if (cs.pending.isEmpty()) {
                cs.deadlineNanos = 0;
            } else if (cs.deadlineNanos == 0) {
                cs.deadlineNanos = now + cfg.reorderWindowNanos();
            }
        }
    }

    /** 缺口超时 / pending 超限：强制下发 + Hint（客户端以本地连续水位补洞，D2） */
    void flushExpired(LaneState st, long now) {
        for (var entry : st.channels.entrySet()) {
            ChannelState cs = entry.getValue();
            if (cs.pending.isEmpty()) {
                continue;
            }
            boolean expired = cs.deadlineNanos != 0 && now >= cs.deadlineNanos;
            boolean overflow = cs.pending.size() >= cfg.reorderMaxPending();
            if (!expired && !overflow) {
                continue;
            }
            List<ChatMsg> out = new ArrayList<>(cs.pending.values());
            reorderBuffered.addAndGet(-cs.pending.size());
            long maxMid = cs.pending.lastKey();
            cs.pending.clear();
            cs.deadlineNanos = 0;
            cs.expectedMid = maxMid + 1;
            emit(st, entry.getKey(), cs, out, now);
            MetricsManager.increment(ChatMetric.FANOUT_REORDER_TIMEOUT, "cause", expired ? "window" : "overflow");
            st.pendingHints.merge(new HintKey(entry.getKey(), cs.broadcastAll), maxMid, Math::max);
        }
    }

    /**
     * Hint 下发（D1/D2 共用出口）：drain 收件箱 + 本地缺口 Hint，合并后每 (ck, broadcastAll) 一帧 6303。
     * <p>
     * Hint 由 lane 线程发送（不是 event-loop）：lane 一定在运行（队列满只说明它忙），
     * 每轮至多间隔 hint-flush-ms 就 flush ⇒ Hint 不会因队列满而发不出。
     * 同 ck 的消息帧与 Hint 帧在同一 lane 串行 ⇒ 不会出现「Hint 早于它描述的消息」。
     */
    void flushHints(int laneIdx, LaneState st, long now) {
        if (now < st.nextHintFlushNanos) {
            return;
        }
        st.nextHintFlushNanos = now + cfg.hintFlushNanos();
        drainHints(laneIdx, st);
        emitHints(st);
    }

    /** 收件箱 drain：跨线程 hintInbox → 本地 pendingHints（弱一致迭代 + remove：并发写入安全） */
    private void drainHints(int laneIdx, LaneState st) {
        ConcurrentHashMap<HintKey, Long> inbox = hintInbox[laneIdx];
        if (inbox != null) {
            for (var it = inbox.entrySet().iterator(); it.hasNext(); ) {
                var e = it.next();
                st.pendingHints.merge(e.getKey(), e.getValue(), Math::max);
                it.remove();
            }
        }
    }

    /** 发送本地 pendingHints（每 (ck, broadcastAll) 一帧 6303） */
    private void emitHints(LaneState st) {
        if (st.pendingHints.isEmpty()) {
            return;
        }
        for (var e : st.pendingHints.entrySet()) {
            HintKey k = e.getKey();
            ByteString body = ChatHintNtf.newBuilder()
                    .setCk(k.ck()).setLatestMid(e.getValue()).build().toByteString();
            fanoutToGateways(k.ck(), k.broadcastAll(), ChatNtfCmd.CHAT_HINT_NTF, body, 0L);
            MetricsManager.increment(ChatMetric.FANOUT_HINT_SENT, "reason", "merged");
        }
        st.pendingHints.clear();
    }

    /** LRU + 空闲淘汰：私聊频道基数极大必须封顶；淘汰前先把 pending 发出去（不丢消息，D2） */
    void evictIdle(LaneState st, long now) {
        long idleNanos = TimeUnit.MINUTES.toNanos(5);
        st.channels.entrySet().removeIf(e ->
                now - e.getValue().lastTouchNanos > idleNanos && e.getValue().pending.isEmpty());
        while (st.channels.size() > cfg.reorderMaxChannels()) {
            var oldest = st.channels.entrySet().iterator().next();      // accessOrder ⇒ 首个最久未用
            ChannelState cs = oldest.getValue();
            if (!cs.pending.isEmpty()) {
                List<ChatMsg> out = new ArrayList<>(cs.pending.values());
                reorderBuffered.addAndGet(-cs.pending.size());
                cs.pending.clear();
                emit(st, oldest.getKey(), cs, out, now);
            }
            st.channels.remove(oldest.getKey());
        }
    }

    /**
     * 停机终排空（doc/50 §7.3 扩展）：buffer 内消息尽力下发 + drain 并发送已存在的
     * Hint 收件箱/pendingHints（正常 DRAINING 不静默丢 Hint）。
     */
    private void finalDrain(int idx, LaneState st) {
        long now = System.nanoTime();
        for (var entry : st.channels.entrySet()) {
            ChannelState cs = entry.getValue();
            if (!cs.pending.isEmpty()) {
                List<ChatMsg> out = new ArrayList<>(cs.pending.values());
                reorderBuffered.addAndGet(-cs.pending.size());
                cs.pending.clear();
                emit(st, entry.getKey(), cs, out, now);
            }
        }
        st.channels.clear();
        drainHints(idx, st);
        emitHints(st);
    }

    /** 成帧下发。世界频道超过每秒预算时只记 Hint，正文留给历史热窗。 */
    private void emit(LaneState st, String ck, ChannelState cs, List<ChatMsg> msgs, long now) {
        MetricsManager.record(ChatMetric.FANOUT_BATCH_SIZE, msgs.size());
        MetricsManager.record(ChatMetric.FANOUT_REORDER_DELAY,
                Duration.ofNanos(Math.max(0, now - cs.lastTouchNanos)));
        if (ck.startsWith("wd:") && !cs.worldBudget.admit(msgs.size(), now)) {
            long mid = msgs.get(msgs.size() - 1).getMid();
            st.pendingHints.merge(new HintKey(ck, cs.broadcastAll), mid, Math::max);
            MetricsManager.increment(ChatMetric.FANOUT_HINT_SENT, "reason", "world_budget");
            return;
        }
        ByteString body = BatchChatMsgNtf.newBuilder().addAllMsgs(msgs).setDropped(0).build().toByteString();
        fanoutToGateways(ck, cs.broadcastAll, ChatNtfCmd.BATCH_CHAT_MSG_NTF, body, msgs.getFirst().getUid());
    }

    /**
     * 单份 body 扇出（doc/refactor/46 §4.4）：去掉 excludeRole 过滤——发送者会收到含自己
     * 消息的批，客户端 {@code onMessage} mid+uid 双去重兜底（D3）。
     * <p>
     * protected = 可测性出口（doc/refactor/49 §8：测试子类覆写捕获输出，绕开 gateway client）。
     */
    protected void fanoutToGateways(String ck, boolean broadcastAll, int cmdId, ByteString body, long msgId) {
        // 1. 目标集合（快照语义：遍历期间的增删安全）
        List<ChannelId> targets;
        if (broadcastAll) {
            targets = List.copyOf(channelByRole.values());
        } else {
            Set<ChannelId> conns = byRoom.get(ck);
            targets = conns == null ? List.of() : List.copyOf(conns);
        }
        if (targets.isEmpty()) {
            // 诊断信号：频道无订阅者（登录注册未执行 / ck 不匹配）
            log.warn("[chat-fanout] 广播无接收者: ck={}, msgId={}, broadcastAll={}, indexRooms={}, online={}",
                    ck, msgId, broadcastAll, byRoom.size(), channelByRole.size());
            return;
        }

        // 2. 按 gatewayServerId 分组。订阅未变时复用已建好的 PbChannelId。
        Map<Integer, List<PbChannelId>> byGateway;
        if (broadcastAll) {
            byGateway = GatewayFanoutPlan.of(channelByRole.values()).byGateway;
        } else {
            int epoch = membershipEpoch.get();
            GatewayFanoutPlan cached = fanoutSnap.get(ck);
            if (cached == null || cached.epoch != epoch) {
                cached = GatewayFanoutPlan.of(epoch, targets);
                fanoutSnap.put(ck, cached);
                if (membershipEpoch.get() != epoch) {
                    fanoutSnap.remove(ck, cached);
                }
            }
            byGateway = cached.byGateway;
        }

        // 3. 逐 gateway 组发通用 batch（body 直存原始下行字节，
        //    gateway 侧转入 GatewayMessage.body 零解码直通）
        RpcGatewayServiceClient svc = gateway();
        if (svc == null) {
            log.warn("[chat-fanout] gateway client 不可用，跳过广播 ck={}", ck);
            return;
        }
        for (Map.Entry<Integer, List<PbChannelId>> e : byGateway.entrySet()) {
            BatchGatewayMessage.Builder batch = BatchGatewayMessage.newBuilder()
                    .setCmdId(cmdId)
                    .addAllChannelList(e.getValue())
                    .setRouteMeta(RpcRoutes.direct(ServerType.GATEWAY, e.getKey()).toProto());
            batch.setBody(body);
            svc.batchAsyncMessage(batch.build());
        }
        MetricsManager.increment(ChatMetric.FANOUT_TARGETS, "mode",
                broadcastAll ? "broadcast_all_conns" : "broadcast_room");
        if (log.isDebugEnabled()) {
            log.debug("[chat-fanout] 广播 ck={}, cmdId={}, msgId={}, gateways={}, targets={}",
                    ck, cmdId, msgId, byGateway.size(), targets.size());
        }
    }
}
