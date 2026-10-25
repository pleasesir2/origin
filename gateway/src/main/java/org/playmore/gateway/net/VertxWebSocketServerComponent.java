package org.playmore.gateway.net;

import com.google.protobuf.InvalidProtocolBufferException;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.ServerWebSocket;
import io.vertx.core.net.PemKeyCertOptions;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.playmore.api.config.AppContext;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.login.LoginCmd;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.GatewayMetric;
import org.playmore.common.msg.ChannelId;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.api.session.SessionInfo;
import org.playmore.api.session.SessionRegistry;
import org.playmore.common.protocol.ProtocolNames;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.proto.GatewayMessage;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.util.TimerDefine;
import org.playmore.common.transport.util.TracedTimer;
import org.playmore.common.util.VertxHolder;
import org.playmore.gateway.config.GatewayServerConfig;
import org.playmore.gateway.net.limiter.IpQuotaGuard;

import javax.crypto.spec.SecretKeySpec;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 基于 Vert.x 的 WebSocket 服务器（替代 Netty BaseWebsocketServer）
 * <p>
 * 全链路直传 {@link GatewayMessage}（Protobuf 生成类），语义清晰。
 *
 * @author zhangpeng
 */
public abstract class VertxWebSocketServerComponent implements ComponentLifecycle {

    private static final Logger log = LogManager.getLogger(VertxWebSocketServerComponent.class);


    public static final int MAX_CONNECT = 10000;

    /**
     * WebSocket 监听端口
     */
    private final int port;

    /**
     * Vert.x HttpServer 实例
     */
    private HttpServer httpServer;

    /**
     * 连接映射：channelId → ConnectionContext
     */
    private final ConcurrentMap<ChannelId, ConnectionContext> connectionMap = new ConcurrentHashMap<>();

    /**
     * 当前活跃连接数
     */
    public final AtomicInteger maxConnect = new AtomicInteger(0);

    /**
     * 消息计数（统计用）
     */
    public final AtomicInteger maxMessage = new AtomicInteger(0);

    /**
     * 每 IP 握手速率与连接数配额（安全审计 issue 2：防单 IP 连接风暴）
     */
    private final IpQuotaGuard ipQuotaGuard = new IpQuotaGuard();

    /**
     * 服务端 WS PING 扫描器周期定时器 ID（null = 未启动；stop() 时取消，防停服残留）
     */
    private volatile Long pingSweeperTimerId;

    /**
     * 读空闲超时（秒）
     */
    private static final int READER_IDLE_SECONDS = 360;

    /**
     * 空闲定时器重置节流粒度（毫秒）：该时长内的重复重置直接跳过，
     * 避免高频上行场景每消息 cancel+setTimer 的定时器翻动。
     */
    private static final long IDLE_TIMER_RESET_GRANULARITY_MS = 10_000L;

    public VertxWebSocketServerComponent(int port) {
        this.port = port;
    }

    @Override
    public String name() {
        return "vertx-websocket-server";
    }

    @Override
    public void start() {
        Vertx vertx = VertxHolder.vertx;
        GatewayServerConfig config = AppContext.getBean(GatewayServerConfig.class);

        // 构建 HttpServer 配置
        HttpServerOptions options = new HttpServerOptions()
                .setPort(port)
                .setMaxWebSocketFrameSize(65535)
                .setMaxWebSocketMessageSize(65535);

        // SSL 配置
        if (config.isSslEnable()) {
            String certPath = config.getSslPath() + "/" + config.getCertificateFile();
            String keyPath = config.getSslPath() + "/" + config.getPrivateKeyFile();
            options.setSsl(true)
                    .setKeyCertOptions(new PemKeyCertOptions()
                            .setCertPath(certPath)
                            .setKeyPath(keyPath));
            log.info("SSL 证书已配置: cert={}, key={}", certPath, keyPath);
        }

        // TCP 配置
        options.setTcpNoDelay(true)
                .setTcpKeepAlive(true)
                .setReuseAddress(true)
                .setAcceptBacklog(1024);

        httpServer = vertx.createHttpServer(options);

        // 每 IP 配额清理定时器
        ipQuotaGuard.start(vertx);

        // 服务端 WS PING 扫描器（单定时器全连接扫，默认开启，置 gateway.ws.ping.enabled=false
        // 可关）：周期向所有连接发协议层 PING（2 字节），主要价值是穿越 NAT/LB 的空闲回收
        // 与半开连接主动探测；pong 应答会重置空闲定时器（见 handleWebSocket）
        startPingSweeperIfEnabled(vertx);

        // WebSocket 连接处理
        httpServer.webSocketHandler(this::handleWebSocket);

        // 启动服务器：同步等待绑定结果。端口被占（如 IDEA 内置服务）等失败场景必须
        // 抛出异常让进程 fail-fast，避免只打 error 日志但进程活着的「假启动成功」。
        // 本方法由 ComponentManager 在 main 线程调用（非 event-loop），阻塞等待是安全的。
        try {
            httpServer.listen().toCompletionStage().toCompletableFuture().join();
            log.info("+++++++++++++++++++++++++++ Vertx WebSocket Server 启动成功, 端口: {}", port);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Vertx WebSocket Server 启动失败, 端口: " + port + ", e: " + e.getMessage(), e);
        }
    }

    /**
     * 处理新的 WebSocket 连接
     */
    private void handleWebSocket(ServerWebSocket ws) {
        // 只接受根路径 "/"
        if (!"/".equals(ws.path())) {
            ws.close();
            return;
        }

        // 每 IP 握手配额（安全审计 issue 2）：握手速率 + 每 IP 存活连接上限。
        // 被拒连接此时尚未注册任何 handler/计数，直接 close 无泄漏。
        String remoteIp;
        try {
            remoteIp = ws.remoteAddress() == null ? null : ws.remoteAddress().host();
        } catch (Exception e) {
            remoteIp = null;
        }
        IpQuotaGuard.HandshakeVerdict verdict =
                ipQuotaGuard.tryAcquireHandshake(remoteIp, System.currentTimeMillis());
        if (!verdict.allowed()) {
            log.warn("IP 配额超限, 拒绝连接: ip={}, 原因: {}", remoteIp, verdict.reason());
            ws.close();
            return;
        }

        // 连接数检查（CAS 保证「检查 + 自增」原子：并发握手不会短暂突破 MAX_CONNECT）
        int total;
        do {
            total = maxConnect.get();
            if (total >= MAX_CONNECT) {
                log.info("WebSocket 连接数过多, 拒绝连接: {}, 当前: {}", ws.remoteAddress(), total);
                ws.close();
                return;
            }
        } while (!maxConnect.compareAndSet(total, total + 1));
        log.info("WebSocket 连接激活: {} → {}, 当前总连接数: {}", ws.remoteAddress(), ws.localAddress(), total + 1);
        ipQuotaGuard.onConnected(remoteIp);

        // 出站队列上限：默认 8 个 frame，对游戏消息而言过小（一次聊天批量推送就能填满）。
        // 显式放大到可容纳一次推送突发，同时保证 writeQueueFull() 能在堆积失控前先亮红灯。
        ws.setWriteQueueMaxSize(writeQueueMaxSize());

        // 创建连接上下文
        ConnectionContext connCtx = new ConnectionContext(ws);

        // 出向合帧器（默认开启：gateway.outbound.coalesce.enabled=false 可关）；
        // 关键回包走 offerUrgent 零窗口等待（见 writeMsg）。两个回调让背压状态的判定点
        // 落在「真正写出」时刻：丢弃 → 记账/踢出；写成功 → 清除背压计时
        connCtx.setOutboundCoalescer(OutboundCoalescer.createIfEnabled(ws, VertxHolder.vertx,
                () -> onCoalesceBackpressure(connCtx), connCtx::clearWriteQueueFull));

        // 延迟检查确认消息
        int checkInterval = AppContext.getBean(
                org.playmore.gateway.component.GateServerComponent.class).getCheckConnectInterval();
        if (checkInterval > 0) {
            // 入口级追踪统一由 TracedTimer 包装（触发时一条 root trace）
            long timerId = TracedTimer.setDelay((long) checkInterval * 1000,
                    TimerDefine.WsConnectConfirm, _ -> {
                        if (connCtx.getChannelId() == null) {
                            closeConnection(connCtx, "未在 " + checkInterval + "s 内发送确认消息");
                        }
                    });
            connCtx.setCheckTimerId(timerId);
        }

        // 心跳空闲检测定时器
        resetIdleTimer(connCtx);

        // 接收二进制消息
        ws.binaryMessageHandler(buffer -> {
            // 重置空闲定时器
            resetIdleTimer(connCtx);

            // 解码并分发消息
            try {
                handleBinaryMessage(connCtx, buffer);
            } catch (Exception e) {
                log.error("处理WebSocket消息异常, channelId: {}, e: {}", connCtx.getChannelId(), e);
                closeConnection(connCtx, "消息处理异常: " + e.getMessage());
            }
        });

        // 服务端 PING 的 PONG 应答同样重置空闲定时器：只发应用层心跳的客户端（现状）
        // 与应答 WS PING 的客户端（浏览器自动 pong）都能维持存活；不应答的客户端行为
        // 与无 PING 完全一致（空闲超时照常触发），零回归风险
        ws.pongHandler(buffer -> resetIdleTimer(connCtx));

        // 连接关闭处理
        ws.closeHandler(v -> handleDisconnect(connCtx));

        // 异常处理
        ws.exceptionHandler(t -> {
            String reason = t.getMessage();
            log.error("WebSocket 异常, channelId: {}, e: {}", connCtx.getChannelId(), t);
            handleDisconnect(connCtx);
        });
    }

    /**
     * 处理二进制消息
     */
    protected abstract void handleBinaryMessage(ConnectionContext connCtx, Buffer buffer);

    /**
     * 连接断开时的回调
     */
    protected abstract void onDisconnect(ConnectionContext connCtx);

    /**
     * 重置心跳空闲检测定时器。
     * <p>
     * 节流：高频上行时每条消息都 cancel+setTimer 是无意义的
     * 定时器翻动；定时器已存在且距上次重置不足 {@link #IDLE_TIMER_RESET_GRANULARITY_MS}
     * 时直接跳过。代价仅为最坏空闲超时从 {@code READER_IDLE_SECONDS} 变为
     * {@code READER_IDLE_SECONDS + 节流粒度}，对 360s 的超时无语义影响。
     */
    private void resetIdleTimer(ConnectionContext connCtx) {
        long now = System.currentTimeMillis();
        if (connCtx.getIdleTimerId() != null
                && now - connCtx.getLastIdleResetMs() < IDLE_TIMER_RESET_GRANULARITY_MS) {
            return;
        }
        Long oldTimerId = connCtx.getIdleTimerId();
        if (oldTimerId != null) {
            VertxHolder.vertx.cancelTimer(oldTimerId);
        }

        // 入口级追踪统一由 TracedTimer 包装（触发时一条 root trace）
        long timerId = TracedTimer.setDelay((long) READER_IDLE_SECONDS * 1000,
                TimerDefine.WsIdleCheck, id -> {
                    closeConnection(connCtx, "心跳超时（" + READER_IDLE_SECONDS + "s 无消息）");
                });
        connCtx.setIdleTimerId(timerId);
        connCtx.setLastIdleResetMs(now);
    }

    /**
     * 处理连接断开（统一清理逻辑）
     * <p>
     * 包私有可见：生产路径仅由 {@code ws.closeHandler}/{@code ws.exceptionHandler} 及
     * {@link #closeConnection} 的失败兜底触发；单测用它模拟"晚到的旧连接 close 回调"。
     * <p>
     * 幂等保证：{@link ConnectionContext#markClosed()} CAS 保证同一连接只清理一次
     * （timer 取消、connectionMap 移除、连接计数 -1、{@link #onDisconnect} 回传各执行一次）。
     */
    void handleDisconnect(ConnectionContext connCtx) {
        if (!connCtx.markClosed()) {
            return;
        }
        // 服务端主动关闭已由 closeConnection 抢先标记；走到这里仍未标记的视为客户端自发断开
        connCtx.markCloseInitiator(ConnectionContext.CloseInitiator.CLIENT, "客户端断开/网络异常");

        ChannelId channelId = connCtx.getChannelId();

        if (connCtx.getIdleTimerId() != null) {
            VertxHolder.vertx.cancelTimer(connCtx.getIdleTimerId());
        }
        if (connCtx.getCheckTimerId() != null) {
            VertxHolder.vertx.cancelTimer(connCtx.getCheckTimerId());
        }
        // 出向合帧器：取消窗口定时器并丢弃积压（连接已断，客户端重连后全量重同步）
        if (connCtx.getOutboundCoalescer() != null) {
            connCtx.getOutboundCoalescer().close();
        }

        if (channelId != null) {
            // 条件删除：仅当映射仍指向本连接时才移除。
            // 旧连接的 close 回调可能晚于同 key 新连接的注册，无条件 remove 会误删新连接。
            connectionMap.remove(channelId, connCtx);
        }

        int total = maxConnect.decrementAndGet();
        MetricsManager.increment(GatewayMetric.CONNECTION_CLOSE,
                "initiator", connCtx.getCloseInitiator() == ConnectionContext.CloseInitiator.SERVER ? "server" : "client");
        ipQuotaGuard.onDisconnected(connCtx.getRemoteIp());
        if (channelId != null) {
            log.info("WebSocket 连接断开, roleId: {}, channelId: {}, initiator: {}, closeReason: {}, 剩余连接数: {}",
                    connCtx.getRoleId(), channelId, connCtx.getCloseInitiator(), connCtx.getCloseReason(), total);
        }

        onDisconnect(connCtx);
    }

    /**
     * 关闭连接（服务端主动关闭入口）
     * <p>
     * 在发起 WebSocket close 前标记 {@link ConnectionContext.CloseInitiator#SERVER}
     * （首写获胜：连接已被客户端先行断开时保留 CLIENT 标记）。
     * 统一清理（timer/connectionMap/计数）不在此方法内做，而是等 ws close 回调进入
     * {@link #handleDisconnect} 完成；若 close 本身失败（回调可能不再触发），
     * 由本方法兜底调用 {@link #handleDisconnect}，保证清理与计数不泄漏。
     *
     * @return close 结果 Future（已成功关闭的连接视为成功；close 抛异常/失败为 failedFuture）
     */
    public Future<Void> closeConnection(ConnectionContext connCtx, String reason) {
        if (connCtx == null) {
            return Future.succeededFuture();
        }
        connCtx.markCloseInitiator(ConnectionContext.CloseInitiator.SERVER, reason);
        if (connCtx.isClosed()) {
            // 已关闭（或正在关闭）的连接幂等返回成功
            return Future.succeededFuture();
        }
        log.warn("关闭 WebSocket 连接, roleId: {}, channelId: {}, reason: {}",
                connCtx.getRoleId(), connCtx.getChannelId(), reason);
        Future<Void> closeFuture;
        try {
            closeFuture = connCtx.getWebSocket().close();
        } catch (Exception e) {
            closeFuture = Future.failedFuture(e);
        }
        if (closeFuture == null) {
            closeFuture = Future.succeededFuture();
        }
        closeFuture.onComplete(ar -> {
            if (ar.failed()) {
                log.warn("WebSocket close 执行失败, roleId: {}, channelId: {}, e: {}",
                        connCtx.getRoleId(), connCtx.getChannelId(), ar.cause());
                // close 失败时 closeHandler 未必触发，兜底执行统一清理（markClosed 保证只执行一次）
                handleDisconnect(connCtx);
            }
        });
        return closeFuture;
    }

    // ======================== 连接管理 ========================

    /**
     * 添加连接到映射
     * <p>
     * 同 key 重复注册时直接覆盖并关闭旧连接；旧连接随后的 close 回调经
     * {@link #handleDisconnect} 条件删除保护，不会误删这里注册的新连接。
     */
    public void addConnection(ChannelId channelId, ConnectionContext connCtx) {
        ConnectionContext old = connectionMap.put(channelId, connCtx);
        if (old != null && old != connCtx) {
            log.error("channelId 重复, channelId: {}, 关闭旧连接", channelId);
            closeConnection(old, "channelId 重复");
        }
    }

    /**
     * 获取连接
     */
    public ConnectionContext getConnection(ChannelId channelId) {
        return connectionMap.get(channelId);
    }

    /**
     * 条件移除：仅当映射仍指向 expected 连接时才删除。
     * <p>
     * 供 W2-3 断连控制"原子认领关闭权"使用：认领成功的请求负责关闭连接；
     * 认领失败说明连接已被移除（回 NOT_FOUND）或已被同 key 新连接替换（回 STALE）。
     *
     * @return true=移除成功（本调用方获得关闭权）
     */
    protected boolean removeConnection(ChannelId channelId, ConnectionContext expected) {
        if (channelId == null || expected == null) {
            return false;
        }
        return connectionMap.remove(channelId, expected);
    }

    /**
     * 断开指定连接
     */
    public void disConnect(ChannelId channelId) {        if (channelId == null) {
            return;
        }
        // remove 返回当前映射值并解除映射，仅关闭取到的这个连接；
        // 其后的 close 回调走 handleDisconnect 条件删除，互不影响
        ConnectionContext connCtx = connectionMap.remove(channelId);
        if (connCtx != null) {
            closeConnection(connCtx, "服务端主动断开");
        }
    }

    /**
     * 断开指定游戏服的所有连接（兼容入口，默认原因「游戏服下线」）
     */
    public void disConnectServer(Integer gameServerId) {
        disConnectServer(gameServerId, "游戏服下线");
    }

    /**
     * 断开指定游戏服的所有连接（服务下线通知路径；幂等：重复通知无副作用）
     *
     * @param gameServerId 目标游戏服 serverId（精确匹配连接归属）
     * @param reason       断连原因（仅用于日志/观测）
     */
    public int disConnectServer(Integer gameServerId, String reason) {
        log.warn("刷掉下线的game Rpc服务, gameServerId: {}, reason: {}", gameServerId, reason);
        AtomicInteger kicked = new AtomicInteger();
        connectionMap.values().removeIf(connCtx -> {
            Integer serverId = connCtx.getGameServerId();
            if (serverId != null && serverId.equals(gameServerId)) {
                connCtx.setGameServerSyncOffline(true);
                // 会话注册表 unbind：game 下线刷连接时解绑
                unbindSession(connCtx);
                closeConnection(connCtx, reason);
                kicked.incrementAndGet();
                return true;
            }
            return false;
        });

        log.info("刷掉下线的game Rpc服务, gameServerId: {}, reason: {}, kicked: {}",
                gameServerId, reason, kicked.get());
        return kicked.get();
    }

    /**
     * 消息转发给玩家（接收 GatewayMessage，直接从 payload 中提取 bytes 写回客户端）
     */
    public void forwardMsg2Player(GatewayMessage msg) {
        PbChannelId pbChannelId = msg.getChannelId();
        if (!msg.hasChannelId()) {
            log.error("roleId: {}, channelId is null", msg.getRoleId());
            return;
        }

        // 将 PbChannelId 转为 ChannelId 用于查找连接
        ChannelId channelId = new ChannelId(pbChannelId.getChannelId(), pbChannelId.getGatewayServerId());
        ConnectionContext connCtx = connectionMap.get(channelId);
        if (connCtx != null && !connCtx.isClosed()) {
            // 热路径日志降级：3000 CCU 下每包 2 条 INFO 是纯吞吐税，排障用 DEBUG 开关
            if (log.isDebugEnabled()) {
                log.debug("⇐ 收到 Game 回包, roleId: {}, cmdId: {}, code: {}, channelId: {}, bodyLen: {}",
                        msg.getRoleId(), ProtocolNames.tag(msg.getCmdId()), msg.getCode(), channelId,
                        msg.hasBody() ? msg.getBody().size() : 0);
            }
            writeMsg(connCtx, msg);
        } else {
            log.warn("Game 回包找不到连接或已关闭, roleId: {}, cmdId: {}, channelId: {}",
                    msg.getRoleId(), ProtocolNames.tag(msg.getCmdId()), channelId);
        }
    }

    /**
     * 编码并写入消息到 WebSocket
     */
    private void writeMsg(ConnectionContext connCtx, GatewayMessage msg) {
        try {
            if (msg.getCmdId() == getBeginGameRsCmd()
                    && msg.getRoleId() > 0
                    && connCtx.getRoleId() == null) {
                connCtx.setRoleId(msg.getRoleId());
                connCtx.setRqTime(null);

                // 会话注册表 bind：网关一旦知道这条连接属于谁，就注册登记
                bindSession(connCtx, msg.getRoleId());
            }

            ServerWebSocket ws = connCtx.getWebSocket();
            OutboundCoalescer coalescer = connCtx.getOutboundCoalescer();

            // 慢客户端保护：客户端 TCP 接收窗口关闭时（弱网/挂后台/抓包器），Vert.x 会把
            // 待发数据无上限地堆在 Netty 出站缓冲里。3000 CCU 下只要几十条这样的连接，
            // 累积的堆外/堆内缓冲就足以把网关拖入 GC 风暴甚至 OOM。
            // 策略：队列满时丢弃本条推送；持续超过阈值说明该客户端已无法跟上，踢掉让其重连重新同步。
            if (ws.writeQueueFull()) {
                long backpressureMs = connCtx.recordWriteQueueFull(System.currentTimeMillis());
                if (backpressureMs >= slowClientMaxBackpressureMs()) {
                    MetricsManager.increment(GatewayMetric.SLOW_CLIENT_KICKED);
                    closeConnection(connCtx, "出站积压超过 " + slowClientMaxBackpressureMs()
                            + "ms（慢客户端），已丢弃 " + connCtx.droppedMsgCount() + " 条");
                    return;
                }
                MetricsManager.increment(GatewayMetric.OUTBOUND_DROPPED);
                log.warn("出站队列已满，丢弃消息, roleId: {}, cmdId: {}, 背压持续: {}ms",
                        msg.getRoleId(), ProtocolNames.tag(msg.getCmdId()), backpressureMs);
                return;
            }
            // 背压状态恢复的判定点：
            // - 直写模式：此处的「队列不满」即真实写出时刻的状态，可立即清除；
            // - 合帧模式：此处只是「入队瞬间」快照，真正写出推迟约 window-ms。若在此清除，
            //   背压计时会被每条 offer 反复清零，慢客户端永远累积不到踢出阈值（保护失效）。
            //   故交由合帧器 onWritable 回调在真正写成功时清除（见 onCoalesceWritable）。
            if (coalescer == null) {
                connCtx.clearWriteQueueFull();
            }

            // 从 Any payload 中提取原始 bytes
            byte[] body = extractPayloadBytes(msg);

            // 编码消息
            byte[] encoded = encodeMessage(body, msg.getCmdId(), connCtx.getAesKey());
            if (log.isDebugEnabled()) {
                log.debug("⇒ 发送给客户端, roleId: {}, cmdId: {}, channelId: {}, bodyLen: {}, encodedLen: {}, aes: {}",
                        msg.getRoleId(), ProtocolNames.tag(msg.getCmdId()), connCtx.getChannelId(), body.length, encoded.length,
                        connCtx.getAesKey() != null ? "on" : "off");
            }

            // 关键回包（登录应答）经 offerUrgent：零窗口等待，但严格走单写者 FIFO——
            // 与普通消息的全局相对顺序、背压复查完全统一（不从其他线程直写绕过保序纪律）；
            // 其余消息走普通合帧；未启用合帧时统一退化为直写（行为与旧版一致）
            if (coalescer != null) {
                if (msg.getCmdId() == getBeginGameRsCmd()) {
                    coalescer.offerUrgent(Buffer.buffer(encoded));
                } else {
                    coalescer.offer(Buffer.buffer(encoded));
                }
            } else {
                ws.writeBinaryMessage(Buffer.buffer(encoded));
            }
        } catch (Exception e) {
            log.error("向客户端写入协议数据出错, roleId: {}, e: {}", msg.getRoleId(), e);
        }
    }

    /**
     * 服务端 WS PING 扫描器（单定时器 + 全连接扫描，默认开启；
     * {@code gateway.ws.ping.enabled=false} 可关）。
     * <p>
     * 周期向所有活跃连接发协议层 PING（帧头 2 字节 + 4 字节载荷，开销可忽略）：
     * <ul>
     *   <li>穿越 NAT / L4 LB 的空闲映射回收（部分网络设备 60-300s 就回收空闲 UDP/TCP 映射）；</li>
     *   <li>半开连接主动探测（客户端网络静默死亡时 PING 无 PONG，空闲定时器照常踢出）；</li>
     *   <li>PONG 应答会重置空闲定时器（pongHandler 已挂），对标准 WS 客户端（浏览器/主流库
     *       均自动应答）等价于服务端侧心跳。</li>
     * </ul>
     * 不应答 PING 的自研客户端行为与不开启 PING 完全一致，零回归风险。
     */
    private void startPingSweeperIfEnabled(Vertx vertx) {
        boolean enabled = org.playmore.common.config.AppConfig.getBoolean("gateway.ws.ping.enabled", true);
        if (!enabled) {
            return;
        }
        long intervalMs = org.playmore.common.config.AppConfig.getLong("gateway.ws.ping.interval-ms", 60_000L);
        pingSweeperTimerId = vertx.setPeriodic(intervalMs, id -> {
            for (ConnectionContext connCtx : connectionMap.values()) {
                if (connCtx.isClosed()) {
                    continue;
                }
                try {
                    connCtx.getWebSocket().writePing(PING_PAYLOAD);
                } catch (Throwable t) {
                    // 连接写失败：忽略（closeHandler 会走统一清理）
                    log.debug("PING 写入失败（连接可能已关闭）: {}", t.getMessage());
                }
            }
        });
        log.info("WebSocket 服务端 PING 扫描器已启动, intervalMs: {}", intervalMs);
    }

    /** PING 载荷（协议允许空，带时间戳便于人工抓包比对）。 */
    private static final Buffer PING_PAYLOAD = Buffer.buffer(new byte[]{0x70, 0x6D, 0x70, 0x69, 0x6E, 0x67});

    /**
     * 慢客户端判定阈值：出站队列持续满多久后踢掉连接（毫秒）。
     */
    private long slowClientMaxBackpressureMs() {
        return org.playmore.common.config.AppConfig.getLong("gateway.slow-client.max-backpressure-ms", 3000L);
    }

    /**
     * 合帧器背压回调：批次因出站队列满被丢弃时（写者线程，锁外）记账并判定踢出。
     * <p>
     * 与 {@code clearWriteQueueFull}（合帧器 onWritable 回调）配对构成完整背压状态机：
     * 真正写出时刻「满 → 记账、成功 → 清除」。合帧模式下 {@code writeMsg} 的 offer 前
     * 检查只做准入、不再清除状态——否则背压计时被反复清零，慢客户端永远踢不掉。
     * <p>
     * 线程安全说明：{@code recordWriteQueueFull} 为非同步 long 读改写，多 gRPC event-loop
     * 并发下的最坏影响仅为丢弃计数/背压起始时刻轻微偏差（{@code writeMsg} 从多线程调用
     * 时同样存在），不构成正确性问题。
     */
    private void onCoalesceBackpressure(ConnectionContext connCtx) {
        long backpressureMs = connCtx.recordWriteQueueFull(System.currentTimeMillis());
        if (backpressureMs >= slowClientMaxBackpressureMs()) {
            MetricsManager.increment(GatewayMetric.SLOW_CLIENT_KICKED);
            closeConnection(connCtx, "出站积压超过 " + slowClientMaxBackpressureMs()
                    + "ms（慢客户端，合帧批次丢弃），已丢弃 " + connCtx.droppedMsgCount() + " 条");
        }
    }

    /**
     * 单连接出站写队列上限（字节）。
     */
    private int writeQueueMaxSize() {
        return org.playmore.common.config.AppConfig.getInt("gateway.write-queue-max-size", 256 * 1024);
    }

    /**
     * 从 GatewayMessage 提取业务消息体原始 bytes（写给客户端的 body）。
     */
    private byte[] extractPayloadBytes(GatewayMessage msg) {
        return TransportBody.of(msg).toByteArray();
    }

    /**
     * 编码消息为二进制
     */
    protected byte[] encodeMessage(byte[] body, int cmdId, SecretKeySpec aesKey) {
        if (body == null || body.length == 0) {
            body = new byte[0];
        }
        if (aesKey != null) {
            body = org.playmore.gateway.util.CodecUtil.encrypt(body, aesKey);
        }

        int msgLen = 5 + body.length;
        byte[] result = new byte[4 + msgLen];
        // totalLen (4 bytes)
        result[0] = (byte) (msgLen >>> 24);
        result[1] = (byte) (msgLen >>> 16);
        result[2] = (byte) (msgLen >>> 8);
        result[3] = (byte) msgLen;
        // flag (1 byte)
        result[4] = CmdFlag.NORMAL_MSG;
        // cmdId (4 bytes)
        result[5] = (byte) (cmdId >>> 24);
        result[6] = (byte) (cmdId >>> 16);
        result[7] = (byte) (cmdId >>> 8);
        result[8] = (byte) cmdId;
        // body
        System.arraycopy(body, 0, result, 9, body.length);

        return result;
    }

    /**
     * 获取开始游戏响应的 cmdId（子类可覆盖）。
     * <p>统一引用 {@link LoginCmd#BEGIN_GAME_RS}，避免硬编码 cmdId 两处漂移。</p>
     */
    protected short getBeginGameRsCmd() {
        return (short) LoginCmd.BEGIN_GAME_RS;
    }

    /**
     * 会话注册表 bind：将 roleId 绑定到当前连接（写 Redis，TTL 24h）。
     * <p>
     * best-effort：Redis 未启用/失败时不阻断主流程。
     */
    private void bindSession(ConnectionContext connCtx, long roleId) {
        try {
            RedisManagerComponent redis = AppContext.getBean(RedisManagerComponent.class);
            ChannelId channelId = connCtx.getChannelId();
            if (channelId == null) {
                return;
            }
            SessionInfo session = new SessionInfo(
                    roleId, channelId.channelId(), channelId.gatewayServerId(), System.currentTimeMillis());
            SessionRegistry.bind(redis, session);
        } catch (Exception e) {
            log.warn("会话注册表 bind 异常（不影响主流程）, roleId: {}, error: {}", roleId, e.getMessage());
        }
    }

    /**
     * 会话注册表 unbind：解绑 roleId 的当前连接（Lua compare-and-del，防顶号竞态）。
     * <p>
     * best-effort：Redis 未启用/失败时不阻断主流程。
     */
    protected void unbindSession(ConnectionContext connCtx) {
        try {
            Long roleId = connCtx.getRoleId();
            ChannelId channelId = connCtx.getChannelId();
            if (roleId == null || channelId == null) {
                return;
            }
            RedisManagerComponent redis = AppContext.getBean(RedisManagerComponent.class);
            SessionRegistry.unbind(redis, roleId, channelId.channelId());
        } catch (Exception e) {
            log.warn("会话注册表 unbind 异常（不影响主流程）, roleId: {}, error: {}",
                    connCtx.getRoleId(), e.getMessage());
        }
    }

    @Override
    public void stop() {
        ipQuotaGuard.stop(VertxHolder.vertx);
        if (pingSweeperTimerId != null) {
            VertxHolder.vertx.cancelTimer(pingSweeperTimerId);
            pingSweeperTimerId = null;
        }
        if (httpServer != null) {
            // 与 start() 对称：由 ComponentManager 在 main 线程调用（非 event-loop），
            // 阻塞等待 close 完成是安全的，保证停服前连接关闭与清理回调执行完毕
            try {
                httpServer.close().toCompletionStage().toCompletableFuture().join();
            } catch (Exception e) {
                log.error("关闭 Vertx WebSocket Server 异常: {}", e.getMessage());
            }
            log.info("Vertx WebSocket Server 已关闭");
        }
    }

    public int getPort() {
        return port;
    }
}
