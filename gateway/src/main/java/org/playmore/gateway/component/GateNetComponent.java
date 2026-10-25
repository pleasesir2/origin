package org.playmore.gateway.component;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import io.grpc.stub.StreamObserver;
import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import org.playmore.api.config.AppContext;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.config.AppConfig;
import org.playmore.common.constant.SocketStatus;
import org.playmore.common.login.AccountCacheKeys;
import org.playmore.common.metrics.MetricsManager;
import org.playmore.common.metrics.impl.GatewayMetric;
import org.playmore.common.msg.ChannelId;
import org.playmore.common.protocol.ProtocolNames;
import org.playmore.common.transport.TransportBody;
import org.playmore.common.transport.grpc.router.RpcRoutes;
import org.playmore.common.transport.grpc.tracing.OTelInitializer;
import org.playmore.common.transport.proto.DisconnectResult;
import org.playmore.common.transport.proto.RpcGameServiceClient;
import org.playmore.common.transport.proto.GatewayDisconnectRequest;
import org.playmore.common.transport.proto.GatewayDisconnectResponse;
import org.playmore.common.transport.proto.PbChannelId;
import org.playmore.common.transport.proto.RpcRequest;
import org.playmore.common.transport.proto.ServerType;
import org.playmore.common.util.CheckNull;
import org.playmore.common.util.NumberUtil;
import org.playmore.gateway.net.CmdFlag;
import org.playmore.gateway.net.ConnectionContext;
import org.playmore.gateway.net.limiter.RateLimitConfig;
import org.playmore.gateway.net.VertxWebSocketServerComponent;
import org.playmore.gateway.net.task.ConfirmTask;
import org.playmore.gateway.util.CodecUtil;

import javax.crypto.spec.SecretKeySpec;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * 网关 WebSocket 网络组件（基于 Vert.x，替代原 Netty 实现）
 * <p>
 * 全链路直传 {@link RpcRequest}（Protobuf 生成类），消除 POJO 转换。
 *
 * @author zhangpeng
 */
public class GateNetComponent extends VertxWebSocketServerComponent {

    private static final Logger log = LogManager.getLogger(GateNetComponent.class);


    /**
     * proto 定义的 RpcGameService Consumer 代理
     */
    private RpcGameServiceClient gameService;
    private GateServerComponent gatewayServer;
    private GateExecutorComponent executor;

    /**
     * 限流配置访问（外部化：gateway.rate-limit.*，支持压测期不改代码调参）。
     * <p>
     * 注意：<b>不能</b>用 {@code static final} 在类初始化时读取配置——
     * 单元测试不加载 application.conf，静态初始化失败会导致整个类
     * {@code ExceptionInInitializerError} 而无法实例化。
     * {@link RateLimitConfig#get()} 内部已做单例缓存，热路径调用无额外开销。
     */
    private static RateLimitConfig rateLimitConfig() {
        return RateLimitConfig.get();
    }

    public GateNetComponent(int port) {
        super(port);
    }

    /**
     * 延迟初始化依赖（在 Guice 容器完成后调用）
     */
    public void initDependencies() {
        this.gatewayServer = AppContext.getBean(GateServerComponent.class);
        this.gameService = AppContext.getBean(RpcGameServiceClient.class);
        this.executor = AppContext.getBean(GateExecutorComponent.class);
    }

    @Override
    protected void handleBinaryMessage(ConnectionContext connCtx, Buffer buffer) {
        maxMessage.incrementAndGet();

        // ===== 流式多帧解析（P5 出向合帧的对称入口）=====
        // 应用层协议为 [totalLen(4)][flag(1)][cmdId(4)][body] 的连续流，一个 WS 二进制
        // 消息内允许携带多帧（服务端出向合帧 / 客户端批量上行都合法）。
        // 逐帧循环：帧长越界/尾部残帧 = 协议违规，立即关闭（与旧版单帧校验语义一致）。
        int totalLen0 = buffer.length();
        int offset = 0;
        while (offset < totalLen0) {
            int remaining = totalLen0 - offset;
            // 读取消息头：totalLen(4) + flag(1) + cmdId(4)
            if (remaining < 9) {
                log.warn("收到非法短帧, remote: {}, len: {}, 关闭连接", connCtx.getRemoteAddress(), remaining);
                closeConnection(connCtx, "消息长度不足");
                return;
            }

            // 帧视图：单帧快路径直接用原 buffer（零拷贝），多帧时按帧边界切片
            int totalLen = buffer.getInt(offset);
            int frameEnd = offset + 4 + totalLen;
            if (totalLen < 0 || frameEnd > totalLen0) {
                log.warn("帧长度越界, 立即关闭, remote: {}, channelId: {}, totalLen: {}, remaining: {}",
                        connCtx.getRemoteAddress(), connCtx.getChannelId(), totalLen, remaining);
                closeConnection(connCtx, "帧长度越界: totalLen=" + totalLen + ", remaining=" + remaining);
                return;
            }
            Buffer frame = (offset == 0 && frameEnd == totalLen0)
                    ? buffer
                    : buffer.slice(offset, frameEnd);
            byte flag = frame.getByte(4);
            int cmdId = frame.getInt(5);

            // ===== 帧边界显式校验（安全审计 issue 7）：totalLen 必须精确覆盖 flag+cmdId+body，
            // 不再依赖 Buffer 越界异常兜底关闭；按 flag 校验最小体长，任何不一致立即关闭 =====
            if (totalLen != frame.length() - 4) {
                log.warn("帧长度不一致, 立即关闭, remote: {}, channelId: {}, flag: {}, totalLen: {}, actual: {}",
                        connCtx.getRemoteAddress(), connCtx.getChannelId(), flagName(flag), totalLen, frame.length() - 4);
                closeConnection(connCtx, "帧长度不一致: totalLen=" + totalLen + ", actual=" + (frame.length() - 4));
                return;
            }
            // 最小体长：CONFIRM = serverId(4) + token(≥1)；其余 flag 允许空体
            int minBodyLen = (flag == CmdFlag.CONFIRM_CMD) ? 5 : 0;
            if (totalLen < 5 + minBodyLen) {
                log.warn("帧体长度不足, 立即关闭, remote: {}, channelId: {}, flag: {}, totalLen: {}",
                        connCtx.getRemoteAddress(), connCtx.getChannelId(), flagName(flag), totalLen);
                closeConnection(connCtx, "帧体长度不足: totalLen=" + totalLen);
                return;
            }

            // ===== 帧入口统一限流（安全审计 issue 2）：覆盖含 CONFIRM/HEARTBEAT 在内的全部 flag，
            // 防止恶意连接无限制造 Redis 查询、RSA 运算与心跳回包 =====
            if (checkRateLimit(connCtx)) {
                return;
            }

            // ===== 上行防重放（方案 A，安全审计 issue 5）：AES 会话建立后的业务帧携带严格
            // 递增 seq（明文传输但作为 GCM AAD 参与认证）。原样重放 → seq 不再递增被拒；
            // 篡改 seq 绕过 → GCM 认证失败。校验失败立即关闭连接。 =====
            if (antiReplayCheck(connCtx, frame, flag, totalLen)) {
                return;
            }

            // 热路径日志降级：每包 INFO 是纯吞吐税，排障用 DEBUG 开关
            if (log.isDebugEnabled()) {
                log.debug("⇐ 收到客户端消息, remote: {}, channelId: {}, flag: {}, cmdId: {}, totalLen: {}, bodyLen: {}",
                        connCtx.getRemoteAddress(), connCtx.getChannelId(),
                        flagName(flag), ProtocolNames.tag(cmdId), totalLen, Math.max(0, 4 + totalLen - 9));
            }

            switch (flag) {
                case CmdFlag.CONFIRM_CMD -> handleConfirmMessage(connCtx, frame, totalLen);
                case CmdFlag.FIRST_GAME_MSG -> handleGameMessage(connCtx, frame, totalLen, flag, cmdId);
                case CmdFlag.HEART_BEAT -> handleHeartbeat(connCtx);
                case CmdFlag.NORMAL_MSG -> handleNormalMessage(connCtx, frame, totalLen, flag, cmdId);
                default -> {
                    log.warn("未知 flag, 关闭连接, remote: {}, flag: {}", connCtx.getRemoteAddress(), flag);
                    closeConnection(connCtx, "发送的协议没有加标识, flag: " + flag);
                    return;
                }
            }
            offset = frameEnd;
        }
    }

    /** flag 数字 → 可读名（日志展示用） */
    private static String flagName(byte flag) {
        return switch (flag) {
            case CmdFlag.NORMAL_MSG -> "NORMAL(0)";
            case CmdFlag.CONFIRM_CMD -> "CONFIRM(1)";
            case CmdFlag.FIRST_GAME_MSG -> "FIRST_GAME(2)";
            case CmdFlag.HEART_BEAT -> "HEARTBEAT(3)";
            default -> "UNKNOWN(" + flag + ")";
        };
    }

    /**
     * 上行防重放校验（方案 A，安全审计 issue 5）。
     * <p>
     * AES 会话建立后（{@code aesKey != null}），上行业务帧格式扩展为：
     * {@code totalLen(4) + flag(1) + cmdId(4) + seq(8) + 密文体}。
     * seq 明文传输但作为 GCM AAD 参与认证标签计算：
     * <ul>
     *   <li><b>原样重放</b>：seq ≤ lastRecvSeq（不再严格递增）→ 拒绝并断连；</li>
     *   <li><b>篡改 seq 绕过</b>：GCM 认证失败（tag 覆盖 AAD）→ 解密异常断连。</li>
     * </ul>
     * WebSocket 有序可靠传输，应用层不存在合法乱序/丢包，严格要求
     * {@code seq == lastRecvSeq + 1}；跳跃同样意味着注入或协议实现错误，断连。
     * <p>
     * 明文路径不校验：CONFIRM（时尚无密钥，与 aesKey 互斥）、心跳（明文空体不占 seq）、
     * 未协商密钥的调试会话。
     *
     * @return true=校验失败已关闭连接（调用方直接 return）；false=通过或非加密帧
     */
    private boolean antiReplayCheck(ConnectionContext connCtx, Buffer buffer, byte flag, int totalLen) {
        if (connCtx.getAesKey() == null) {
            return false;
        }
        if (flag != CmdFlag.FIRST_GAME_MSG && flag != CmdFlag.NORMAL_MSG) {
            return false;
        }
        // 加密帧最小体长：seq(8) + nonce(12) + tag(16) = 36
        if (totalLen < 5 + 8 + CodecUtil.MIN_CIPHER_FRAME) {
            log.warn("加密帧体长度不足, 立即关闭, remote: {}, channelId: {}, flag: {}, totalLen: {}",
                    connCtx.getRemoteAddress(), connCtx.getChannelId(), flagName(flag), totalLen);
            closeConnection(connCtx, "加密帧体长度不足: totalLen=" + totalLen);
            return true;
        }
        long seq = buffer.getLong(9);
        long expected = connCtx.getLastRecvSeq() + 1;
        if (seq != expected) {
            log.warn("上行序号校验失败, 立即关闭（疑似重放/注入）, remote: {}, channelId: {}, flag: {}, seq: {}, expected: {}",
                    connCtx.getRemoteAddress(), connCtx.getChannelId(), flagName(flag), seq, expected);
            closeConnection(connCtx, "seq 校验失败: seq=" + seq + ", expected=" + expected);
            return true;
        }
        // 校验通过：写入 lastRecvSeq，dispatchToGameServer 以其构造 AAD 解密（同线程同步）
        connCtx.setLastRecvSeq(seq);
        return false;
    }

    /** seq → 8 字节大端 AAD（与客户端 DataView.setBigUint64 大端一致） */
    private static byte[] seqToAad(long seq) {
        return new byte[]{
                (byte) (seq >>> 56), (byte) (seq >>> 48), (byte) (seq >>> 40), (byte) (seq >>> 32),
                (byte) (seq >>> 24), (byte) (seq >>> 16), (byte) (seq >>> 8), (byte) seq};
    }

    /**
     * 处理确认消息（原 ConfirmDecoder.CONFIRM_CMD）
     * <p>
     * token 校验（Redis IO）在 EventLoop 上以 Vert.x Future 流式异步完成，全程无阻塞：
     * 校验通过后才把纯 CPU 的 {@link ConfirmTask}（RSA 密钥协商）投递到 confirm disruptor；
     * token 无效/校验异常则直接在 EventLoop 回空确认包并关连接。
     */
    private void handleConfirmMessage(ConnectionContext connCtx, Buffer buffer, int totalLen) {
        // 状态机（安全审计 issue 2）：连接只允许一次 CONFIRM。重复确认会生成新 channelId
        // 并覆盖旧值，导致 connectionMap 旧 key 永久残留（内存泄漏）；重复确认立即关闭。
        // 此处是 EventLoop 快速检查，权威判定由 ConfirmTask 内的 CAS 兜底（并发双 CONFIRM
        // 都停留在 Redis 校验阶段时，两个都可能通过本检查，最终只有一个能落地）。
        if (connCtx.isConfirmed() || connCtx.getChannelId() != null) {
            log.warn("重复确认消息, 立即关闭, remote: {}, channelId: {}",
                    connCtx.getRemoteAddress(), connCtx.getChannelId());
            closeConnection(connCtx, "重复的确认消息");
            return;
        }

        int serverId = buffer.getInt(9);
        byte[] bytes = buffer.getBytes(13, 4 + totalLen);
        String token = new String(bytes);

        // token 长度上限（安全审计 issue 2）：防超大 token 拖慢 Redis key 计算与 RSA 解析路径
        int maxTokenLength = AppConfig.getInt("gateway.confirm.max-token-length", 4096);
        if (bytes.length > maxTokenLength) {
            log.warn("token 超长, 拒绝连接, remote: {}, tokenLen: {}, max: {}",
                    connCtx.getRemoteAddress(), bytes.length, maxTokenLength);
            closeConnection(connCtx, "token 超长");
            return;
        }

        log.info("收到握手确认包, remote: {}, gameServerId: {}, tokenLen: {}, 异步校验 token",
                connCtx.getRemoteAddress(), serverId, bytes.length);

        RedisManagerComponent redis = AppContext.getBean(RedisManagerComponent.class);
        if (!redis.isEnabled()) {
            // 未启用 Redis 公共缓存：跳过 token 校验（兼容无账号服的本地调试）
            publishConfirmTask(connCtx, bytes, 0L, serverId);
            return;
        }
        // token 校验与一次性消费（TTL 收缩）合并为单次 Redis 往返：Redis 端原子脚本
        // 「GET → 存在则以原值收缩 TTL 并返回，不存在直接返回 nil」（getAndShrinkTtl），
        // 重放窗口从 2h 收缩到短窗口；收缩开关关闭（≤ 0）时退化为纯 GET。
        // 不做硬 DEL：客户端用缓存 token 的断线重连与 beginGame 二次校验不受影响。
        int ttlSeconds = AppConfig.getInt("account.token.consume-ttl-seconds", 300);
        String tokenKey = AccountCacheKeys.tokenKey(token);
        Future<String> tokenLookup = ttlSeconds > 0
                ? redis.getAndShrinkTtl(tokenKey, ttlSeconds)
                : redis.get(tokenKey);
        tokenLookup
                // 快速失败兜底（与原阻塞版 get(3s) 超时语义等价），避免 Redis 无响应时 Future 悬挂
                .timeout(3, TimeUnit.SECONDS)
                .onSuccess(accStr -> {
                    if (accStr == null || accStr.isEmpty()) {
                        rejectConfirm(connCtx, token.length(), "token 无效或已过期");
                        return;
                    }
                    long accountId;
                    try {
                        accountId = Long.parseLong(accStr);
                    } catch (NumberFormatException e) {
                        rejectConfirm(connCtx, token.length(), "token 值非法: " + accStr);
                        return;
                    }
                    log.info("token 校验通过, accountId: {}, remote: {}", accountId, connCtx.getRemoteAddress());
                    publishConfirmTask(connCtx, bytes, accountId, serverId);
                })
                .onFailure(e -> {
                    log.error("token 校验异常, remote: {}, e: {}", connCtx.getRemoteAddress(), e.getMessage());
                    rejectConfirm(connCtx, token.length(), "token 校验异常");
                });
    }

    /**
     * token 校验通过后投递 confirm 任务；队列满时拒绝连接（客户端重连）。
     */
    private void publishConfirmTask(ConnectionContext connCtx, byte[] bytes, long accountId, int serverId) {
        boolean accepted = executor.publishNoOrderReceiveTask(
                new ConfirmTask(connCtx, bytes, accountId, serverId, gatewayServer.getGatewayId(), this));
        if (!accepted) {
            log.warn("握手队列已满，拒绝连接, remote: {}", connCtx.getRemoteAddress());
            closeConnection(connCtx, "握手队列已满，服务器繁忙，请稍后重连");
        }
    }

    /**
     * 拒绝握手：回空确认包（客户端据此感知失败）并关连接。
     */
    private void rejectConfirm(ConnectionContext connCtx, int tokenLen, String reason) {
        log.warn("token 校验失败, 拒绝连接, remote: {}, tokenLen: {}, 原因: {}",
                connCtx.getRemoteAddress(), tokenLen, reason);
        ConfirmTask.sendConfirmResponse(connCtx, "");
        closeConnection(connCtx, reason);
    }

    /**
     * 处理首个游戏消息（原 CmdFlag.FIRST_GAME_MSG，通常为 begingame）
     */
    private void handleGameMessage(ConnectionContext connCtx, Buffer buffer, int totalLen, byte flag, int cmdId) {
        ChannelId channelId = connCtx.getChannelId();
        if (channelId == null || CheckNull.isEmpty(connCtx.getGameServerId())) {
            closeConnection(connCtx, "channelId或服务器id为空, 确认消息未完成");
            return;
        }

        // 限流已由 handleBinaryMessage 帧入口统一执行（覆盖全部 flag）

        // 检测登录消息是否发送过快
        if (connCtx.isRqTooFast(3 * NumberUtil.THOUSAND)) {
            log.error("clientId: {}, send beginGame msg too fast", channelId);
            return;
        }

        connCtx.setRqTime(System.currentTimeMillis());

        // 加密会话帧含 seq 段（体偏移 17），明文调试帧体偏移 9
        int bodyOffset = connCtx.getAesKey() != null ? 17 : 9;
        byte[] bytes = buffer.getBytes(bodyOffset, 4 + totalLen);
        dispatchToGameServer(connCtx, bytes, flag, cmdId);
    }

    /**
     * 处理普通消息（原 CmdFlag.NORMAL_MSG）
     */
    private void handleNormalMessage(ConnectionContext connCtx, Buffer buffer, int totalLen, byte flag, int cmdId) {
        if (CheckNull.isEmpty(connCtx.getRoleId())) {
            closeConnection(connCtx, "beginGame消息还未完成");
            return;
        }

        ChannelId channelId = connCtx.getChannelId();
        if (channelId == null || CheckNull.isEmpty(connCtx.getGameServerId())) {
            closeConnection(connCtx, "channelId或服务器id为空");
            return;
        }

        // 限流已由 handleBinaryMessage 帧入口统一执行（覆盖全部 flag）

        // 加密会话帧含 seq 段（体偏移 17），明文调试帧体偏移 9
        int bodyOffset = connCtx.getAesKey() != null ? 17 : 9;
        byte[] bytes = buffer.getBytes(bodyOffset, 4 + totalLen);
        dispatchToGameServer(connCtx, bytes, flag, cmdId);
    }

    /**
     * 处理心跳消息。
     * <p>
     * 协议：totalLen = flag(1) + cmdId(4) + body，不含自身 4 字节；数组长度 = 4 + totalLen。
     * body 为秒级时间戳 8 字节 → totalLen=13，整包 17 字节。
     * （旧实现 totalLen 误写成 17 且数组少分配 4 字节，h5-client 严格多帧解码判定非法帧断连）
     */
    private void handleHeartbeat(ConnectionContext connCtx) {
        int totalLen = 5 + 8; // flag + cmdId + timestamp
        byte[] result = new byte[4 + totalLen];
        result[0] = (byte) (totalLen >>> 24);
        result[1] = (byte) (totalLen >>> 16);
        result[2] = (byte) (totalLen >>> 8);
        result[3] = (byte) totalLen;
        result[4] = CmdFlag.HEART_BEAT;
        // cmdId = 0
        result[5] = 0;
        result[6] = 0;
        result[7] = 0;
        result[8] = 0;
        // timestamp (8 bytes)
        long timestamp = System.currentTimeMillis() / 1000L;
        result[9] = (byte) (timestamp >>> 56);
        result[10] = (byte) (timestamp >>> 48);
        result[11] = (byte) (timestamp >>> 40);
        result[12] = (byte) (timestamp >>> 32);
        result[13] = (byte) (timestamp >>> 24);
        result[14] = (byte) (timestamp >>> 16);
        result[15] = (byte) (timestamp >>> 8);
        result[16] = (byte) timestamp;

        try {
            connCtx.getWebSocket().writeBinaryMessage(Buffer.buffer(result));
        } catch (Exception e) {
            log.error("发送心跳响应失败: ", e);
        }
    }

    /**
     * 消息频率限流检查
     */
    private boolean checkRateLimit(ConnectionContext connCtx) {
        RateLimitConfig cfg = rateLimitConfig();
        if (!connCtx.tryAcquireRateLimit(cfg, System.currentTimeMillis())) {
            if (connCtx.isMalicious(cfg)) {
                closeConnection(connCtx, "消息发送频率过高, 疑似恶意连接");
            }
            return true;
        }
        return false;
    }

    /**
     * 解码并转发消息到游戏服
     * <p>
     * 直接构建 RpcRequest（Protobuf 生成类），通过 gRPC 转发到 Game 端。
     * 客户端发来的原始 bytes 通过 BytesValue 包装后放入 Any payload。
     * <p>
     * cmdId 取自客户端消息帧头，透传到 {@code RpcRequest.cmdId}，供 Game 端
     * {@code RpcCmdRouter} 按 cmdId 查分发表路由到对应 Handler。
     */
    private void dispatchToGameServer(ConnectionContext connCtx, byte[] bytes, byte flag, int cmdId) {
        // 全链路入口：为每条客户端上行开 root trace（cmdId 低基数）。未采样时
        // span 为 non-recording（不记属性不导出，只留 SpanContext 供传播），成本纳秒级；
        // 采样率由 OTEL_TRACES_SAMPLER 统一控制。作用域内出站 Cast 自动挂接本链路，
        // game 回包链路同 traceId 贯通，追踪后端一条 trace 看全往返。
        try (OTelInitializer.TraceScope ignored = OTelInitializer.beginRootTrace("ws/" + cmdId,
                "ws.cmd_id", cmdId)) {
            dispatchToGameServerTraced(connCtx, bytes, flag, cmdId);
        }
    }

    private void dispatchToGameServerTraced(ConnectionContext connCtx, byte[] bytes, byte flag, int cmdId) {
        // AES 解密（密钥为连接级不可变 SecretKeySpec，nonce 为帧内局部量，无跨线程共享状态）。
        // AAD = 本帧 seq（antiReplayCheck 刚校验并写入 lastRecvSeq，同 EventLoop 线程同步执行，
        // 值即本帧 seq）：seq 被 GCM 认证标签覆盖，篡改帧头 seq 必致解密失败（防重放方案 A）
        SecretKeySpec aesKey = connCtx.getAesKey();
        if (CheckNull.nonEmpty(aesKey)) {
            bytes = CodecUtil.decrypt(bytes, aesKey, seqToAad(connCtx.getLastRecvSeq()));
            log.info("AES 解密成功, remote: {}, cmdId: {}, seq: {}, 解密后 bodyLen: {}",
                    connCtx.getRemoteAddress(), ProtocolNames.tag(cmdId), connCtx.getLastRecvSeq(), bytes.length);
        }

        // 构建 PbChannelId
        ChannelId channelId = connCtx.getChannelId();
        PbChannelId pbChannelId = PbChannelId.newBuilder()
                .setChannelId(channelId.channelId())
                .setGatewayServerId(channelId.gatewayServerId())
                .build();

        log.info("⇒ 转发到 Game 服, channelId: {}, roleId: {}, cmdId: {}, flag: {}, gameServerId: {}, bodyLen: {}",
                channelId, connCtx.getRoleId(), ProtocolNames.tag(cmdId), flagName(flag),
                connCtx.getGameServerId(), bytes.length);

        // 构建 RpcRequest。业务字节统一走 v2 body（TransportBody.writeRaw 零拷贝包装：
        // bytes 是本方法内新分配且此后只读的数组）。
        // traceId 由 Consumer 端静态代理（RpcCallRuntime）自动注入到 gRPC Metadata，不再写入 RpcRequest
        // account_id：注入 CONFIRM 阶段 token 校验得到的可信账号 id（安全审计 issue 6）——
        // Game 端 BeginGameHandler 以此与客户端自报 accountId 强制比对，客户端字段不得覆盖确认态
        RpcRequest.Builder builder = RpcRequest.newBuilder()
                .setRoleId(connCtx.getRoleId() != null ? connCtx.getRoleId() : 0)
                .setAccountId(connCtx.getAccountId() != null ? connCtx.getAccountId() : 0L)
                .setFromServerId(gatewayServer.getGatewayId())
                .setChannelId(pbChannelId)
                .setCmdFlag(flag)
                .setCmdId(cmdId)
                .setRouteMeta(RpcRoutes.direct(ServerType.GAME, connCtx.getGameServerId()).toProto());
        TransportBody.writeRaw(builder, bytes);

        gameService.cast(builder.build());
    }

    /**
     * 处理 Game 发来的断连控制请求（W2 慢玩家物理断连，Gateway 执行侧）
     * <p>
     * 关闭链路时序：
     * <ol>
     *   <li>按完整 {@link ChannelId}（channelId + gatewayServerId）查找连接，未找到回
     *       {@code NOT_FOUND}；</li>
     *   <li>校验连接当前绑定的 roleId 与请求 roleId <b>精确匹配</b>，不匹配回
     *       {@code STALE}（禁止按 roleId 模糊关闭——连接可能已换绑新会话）；
     *       例外：连接尚未绑定 roleId（BeginGame 被拒时角色未绑定）时允许按精确
     *       channelId 关闭——channelId 为网关生成的 UUID，客户端不可伪造，
     *       且本接口仅内部 gRPC 可达；</li>
     *   <li>{@code connectionMap.remove(channelId, connCtx)} 条件删除"原子认领关闭权"：
     *       同一 Channel 的重复 Disconnect 只有一个请求胜出，其余回 NOT_FOUND/STALE，
     *       保证最多关闭一次、连接计数只减一次；</li>
     *   <li>标记 {@link ConnectionContext.CloseInitiator#SERVER} 后复用
     *       {@link #closeConnection} 发起 WebSocket close；close 回调进入
     *       {@code handleDisconnect} 统一清理 timer、connectionMap（条件删除）与计数，
     *       并向 Game 回传 {@code CLIENT_CLOSING}（markClosed CAS 保证只回传一次）；</li>
     *   <li>close 成功回 {@code SUCCESS}；close 抛异常/失败回 {@code CLOSE_FAILED}
     *       并记录告警日志（closeConnection 内部兜底执行 handleDisconnect 清理）。</li>
     * </ol>
     * 异步 ACK：本方法在 gRPC event-loop 线程被调用，ACK 在 vert.x close Future
     * 回调中发出（立即完成的 Future 则同步发出）；调用方
     *
     * @param request          断连控制请求（含 roleId、完整 PbChannelId、原因码、请求序号）
     * @param responseObserver ACK 回包 observer（onNext 自动补 onCompleted）
     */
    public void handleGatewayDisconnect(GatewayDisconnectRequest request,
                                        StreamObserver<GatewayDisconnectResponse> responseObserver) {
        PbChannelId pbChannelId = request.getChannelId();
        String gatewayTag = String.valueOf(pbChannelId.getGatewayServerId());
        MetricsManager.increment(GatewayMetric.DISCONNECT_REQUEST,
                "reason", request.getReason().name(),
                "gateway", gatewayTag);

        ChannelId channelId = new ChannelId(pbChannelId.getChannelId(), pbChannelId.getGatewayServerId());

        ConnectionContext connCtx = getConnection(channelId);
        if (connCtx == null || connCtx.isClosed()) {
            log.info("断连目标连接不存在, roleId: {}, channelId: {}, requestId: {}",
                    request.getRoleId(), pbChannelId.getChannelId(), request.getRequestId());
            respondDisconnect(responseObserver, request, gatewayTag,
                    DisconnectResult.DISCONNECT_RESULT_NOT_FOUND, "connection not found");
            return;
        }

        // roleId 精确校验：连接可能已换绑新会话，只按 roleId 模糊关闭会误伤新连接。
        // 未绑定 roleId 的连接（BeginGame 认证不一致拒绝场景）允许按精确 channelId 关闭，
        // channelId 是网关 CONFIRM 阶段生成的 UUID，客户端无法伪造，且本接口仅内部 gRPC 可达
        Long boundRoleId = connCtx.getRoleId();
        if (boundRoleId != null && boundRoleId.longValue() != request.getRoleId()) {
            log.warn("断连 roleId 不匹配, 拒绝关闭, requestRoleId: {}, boundRoleId: {}, channelId: {}, requestId: {}",
                    request.getRoleId(), boundRoleId, channelId, request.getRequestId());
            respondDisconnect(responseObserver, request, gatewayTag,
                    DisconnectResult.DISCONNECT_RESULT_STALE,
                    "roleId mismatch, bound=" + boundRoleId);
            return;
        }

        // 原子认领关闭权：重复/并发 Disconnect 只有一个请求胜出
        if (!removeConnection(channelId, connCtx)) {
            ConnectionContext current = getConnection(channelId);
            DisconnectResult result = (current == null || current.isClosed())
                    ? DisconnectResult.DISCONNECT_RESULT_NOT_FOUND
                    : DisconnectResult.DISCONNECT_RESULT_STALE;
            log.info("断连关闭权认领失败, roleId: {}, channelId: {}, requestId: {}, result: {}",
                    request.getRoleId(), channelId, request.getRequestId(), result);
            respondDisconnect(responseObserver, request, gatewayTag, result,
                    result == DisconnectResult.DISCONNECT_RESULT_NOT_FOUND
                            ? "connection already closed"
                            : "connection replaced");
            return;
        }

        // 标记服务端主动断连来源（closeConnection 内也会标记，首写获胜，这里显式带上原因码）
        String closeReason = "server kick: " + request.getReason().name()
                + (request.getReasonText().isEmpty() ? "" : " - " + request.getReasonText());
        connCtx.markCloseInitiator(ConnectionContext.CloseInitiator.SERVER, closeReason);

        log.info("执行物理断连, roleId: {}, channelId: {}, reason: {}, requestId: {}",
                request.getRoleId(), channelId, request.getReason(), request.getRequestId());
        Future<Void> closeFuture = closeConnection(connCtx, closeReason);
        closeFuture.onComplete(ar -> {
            if (ar.succeeded()) {
                respondDisconnect(responseObserver, request, gatewayTag,
                        DisconnectResult.DISCONNECT_RESULT_SUCCESS, "connection closed");
            } else {
                log.warn("断连物理关闭失败, roleId: {}, channelId: {}, reason: {}, requestId: {}, e: {}",
                        request.getRoleId(), channelId, request.getReason(), request.getRequestId(), ar.cause());
                respondDisconnect(responseObserver, request, gatewayTag,
                        DisconnectResult.DISCONNECT_RESULT_CLOSE_FAILED,
                        "websocket close failed: " + ar.cause());
            }
        });
    }

    /**
     * 回传断连 ACK 并记录结果指标（result: success/stale/not-found/close-failed）
     */
    private void respondDisconnect(StreamObserver<GatewayDisconnectResponse> responseObserver,
                                   GatewayDisconnectRequest request, String gatewayTag,
                                   DisconnectResult result, String message) {
        MetricsManager.increment(GatewayMetric.DISCONNECT_RESULT,
                "result", result.name(),
                "reason", request.getReason().name(),
                "gateway", gatewayTag);
        responseObserver.onNext(GatewayDisconnectResponse.newBuilder()
                .setResult(result)
                .setMessage(message)
                .setRequestId(request.getRequestId())
                .build());
    }

    @Override
    protected void onDisconnect(ConnectionContext connCtx) {
        // 会话注册表 unbind：连接断开时解绑 roleId（Lua compare-and-del 防顶号竞态）
        unbindSession(connCtx);

        // gameService 已在 initDependencies 后可用，直接发送即可
        if (gameService != null) {
            Integer gameServerId = connCtx.getGameServerId();
            ChannelId channelId = connCtx.getChannelId();
            Long roleId = connCtx.getRoleId();
            if (!connCtx.isGameServerSyncOffline() && channelId != null
                    && roleId != null && Objects.nonNull(gameServerId)) {
                // 构建客户端关闭通知 RpcRequest
                PbChannelId pbChannelId = PbChannelId.newBuilder()
                        .setChannelId(channelId.channelId())
                        .setGatewayServerId(channelId.gatewayServerId())
                        .build();

                RpcRequest request = RpcRequest.newBuilder()
                        .setRoleId(roleId)
                        .setFromServerId(gatewayServer.getGatewayId())
                        .setChannelId(pbChannelId)
                        .setCloseStatus(SocketStatus.CLIENT_CLOSING)
                        .setRouteMeta(RpcRoutes.direct(ServerType.GAME, gameServerId).toProto())
                        .build();

                gameService.cast(request);
            }
        }
    }

    @Override
    public void stop() {
        try {
            super.stop();
        } catch (Exception e) {
            log.error("网关服务器停服报错: {}", e);
        }
    }
}
