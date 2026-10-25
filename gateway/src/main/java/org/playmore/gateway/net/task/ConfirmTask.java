package org.playmore.gateway.net.task;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import io.vertx.core.buffer.Buffer;
import org.playmore.api.disruptor.task.impl.AsyncTask;
import org.playmore.common.msg.ChannelId;
import org.playmore.common.util.AESUtils;
import org.playmore.common.util.JwtUtil;
import org.playmore.common.util.RSAUtils;
import org.playmore.gateway.component.GateNetComponent;
import org.playmore.gateway.net.CmdFlag;
import org.playmore.gateway.net.ConnectionContext;

import javax.crypto.spec.SecretKeySpec;
import java.util.Base64;

/**
 * 握手确认任务（confirm disruptor worker 上执行，纯 CPU，全程无阻塞）。
 * <p>
 * token 校验（Redis IO）已前移到 {@link GateNetComponent} 的 handleConfirmMessage 流式异步链，任务拿到的 accountId 是已验证结果；本任务只做 RSA 密钥协商、
 * 建 channel 与回包。
 */
public class ConfirmTask extends AsyncTask {

    private static final Logger log = LogManager.getLogger(ConfirmTask.class);


    private final ConnectionContext connCtx;
    private final byte[] bytes;
    private final long accountId;
    private final int gameServerId;
    private final int gatewayServerId;
    private final GateNetComponent gateNetComponent;

    public ConfirmTask(ConnectionContext connCtx,
                       byte[] bytes,
                       long accountId,
                       int gameServerId,
                       int gatewayServerId,
                       GateNetComponent gateNetComponent) {
        super(System.currentTimeMillis());
        this.connCtx = connCtx;
        this.bytes = bytes;
        this.accountId = accountId;
        this.gameServerId = gameServerId;
        this.gatewayServerId = gatewayServerId;
        this.gateNetComponent = gateNetComponent;
    }

    @Override
    protected void action() throws Exception {
        // CAS 权威拦截（安全审计 issue 2）：并发双 CONFIRM 都通过 EventLoop 快速检查时，
        // 仅首个能落地；第二个直接关闭连接。首个已注册的 channelId 由 close 回调
        // （handleDisconnect 条件删除）统一清理，connectionMap 不残留旧 key。
        if (!connCtx.markConfirmed()) {
            log.warn("重复确认（disruptor 侧拦截）, 立即关闭, remote: {}, accountId: {}",
                    connCtx.getRemoteAddress(), accountId);
            return;
        }
        String secret = "";
        try {
            log.info("ConfirmTask 开始, remote: {}, accountId: {}, gameServerId: {}",
                    connCtx.getRemoteAddress(), accountId, gameServerId);

            // 1. token 已由 GateNetComponent 异步校验通过，直接落地 accountId
            connCtx.setAccountId(accountId);

            // 2. RSA 加解密得到 AES 密钥（token 同时承载 RSA 公钥，用于网关加解密握手）
            secret = confirmSecretRsa(connCtx, bytes);
            log.info("AES 会话密钥协商完成, accountId: {}, secretLen: {}", accountId, secret.length());

            connCtx.setGameServerId(gameServerId);
            // 创建 channelId：客户端走二进制 WebSocket，未设 text handler，
            // ServerWebSocket.textHandlerID() 返回 null（原 Netty 遗留写法在 Vert.x 4 下失效）。
            // channelId 只需在「网关生成 → 经 PbChannelId 传 game → 回包带回 → 查回连接」链路一致，
            // 不依赖 Vert.x 内部 ID，改用 UUID 保证非空且全局唯一。
            ChannelId channelId = new ChannelId(
                    java.util.UUID.randomUUID().toString(),
                    gatewayServerId);
            connCtx.setChannelId(channelId);
            gateNetComponent.addConnection(channelId, connCtx);

            log.info("玩家确认消息完成, remote: {}, accountId: {}, gatewayServerId: {}, channelId: {}",
                    connCtx.getRemoteAddress(), accountId, gatewayServerId, channelId);
        } catch (Throwable ex) {
            log.error("处理确认消息异常, remote: {}, e: {}", connCtx.getRemoteAddress(), ex);
            secret = "";
        } finally {
            // 回包确认消息
            sendConfirmResponse(connCtx, secret);
        }
    }

    /**
     * RSA 加解密确认（从 CodecUtil 移植）
     * <p>
     * 会话密钥由 {@link AESUtils#createSecretBytes()}（SecureRandom，16 字节全熵）生成，
     * 本地存储与 RSA 下发同源（同一 {@code keyBytes}），客户端用 token 内嵌的
     * RSA 私钥（OAEP）解出后作为 AES-GCM 会话密钥。
     */
    private String confirmSecretRsa(ConnectionContext connCtx, byte[] bytes) throws Exception {
        String token = new String(bytes);
        String publicKey = JwtUtil.getTokenBody(token);
        byte[] keyBytes = AESUtils.createSecretBytes();
        connCtx.setAesKey(new SecretKeySpec(keyBytes, "AES"));
        byte[] clientPublicKey = Base64.getDecoder().decode(publicKey);
        byte[] encryptAesKey = RSAUtils.encryptByPublicKey(keyBytes, clientPublicKey);
        return Base64.getEncoder().encodeToString(encryptAesKey);
    }

    /**
     * 发送确认响应（静态：token 校验失败的拒绝回包在 GateNetComponent 的
     * EventLoop 上直接发出，不经过本任务）
     */
    public static void sendConfirmResponse(ConnectionContext connCtx, String secret) {
        byte[] secretBytes = secret.getBytes();
        // 协议：totalLen = flag(1) + cmdId(4) + body，不含自身 4 字节；数组长度 = 4 + totalLen。
        // （旧实现 totalLen 误含 4 字节头且数组少分配 4 字节，客户端严格多帧解码判定非法帧断连）
        int totalLen = 5 + secretBytes.length;
        byte[] result = new byte[4 + totalLen];
        // totalLen (4 bytes)
        result[0] = (byte) (totalLen >>> 24);
        result[1] = (byte) (totalLen >>> 16);
        result[2] = (byte) (totalLen >>> 8);
        result[3] = (byte) totalLen;
        // flag (1 byte)
        result[4] = CmdFlag.CONFIRM_CMD;
        // cmdId (4 bytes) = 0
        result[5] = 0;
        result[6] = 0;
        result[7] = 0;
        result[8] = 0;
        // secret
        System.arraycopy(secretBytes, 0, result, 9, secretBytes.length);

        try {
            connCtx.getWebSocket().writeBinaryMessage(Buffer.buffer(result));
            log.info("⇒ 已发送确认响应, remote: {}, secretLen: {}, totalLen: {}",
                    connCtx.getRemoteAddress(), secretBytes.length, totalLen);
        } catch (Exception e) {
            log.error("发送确认响应失败, remote: {}, e: {}", connCtx.getRemoteAddress(), e);
        }
    }
}
