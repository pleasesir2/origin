package org.playmore.common.crypto;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * HMAC-SHA256 请求签名/验签工具。
 * <p>
 * 用于替代「明文共享密钥直接比较」的鉴权方式：客户端使用共享密钥对请求的
 * 关键元信息做 HMAC-SHA256 签名，服务端用同一密钥重算并校验。
 * 原始 secret 不再在网络上以明文形式传输，可有效降低密钥泄露风险。
 * <p>
 * <b>规范字符串（canonical string）格式</b>：
 * <pre>
 * METHOD + "\n" + PATH + "\n" + TIMESTAMP + "\n" + SHA256(BODY)
 * </pre>
 * 其中：
 * <ul>
 *   <li>{@code METHOD}：HTTP 方法大写，如 {@code POST}</li>
 *   <li>{@code PATH}：完整请求路径，如 {@code /groovy/execute}</li>
 *   <li>{@code TIMESTAMP}：客户端系统时间，Unix 毫秒</li>
 *   <li>{@code SHA256(BODY)}：请求体 SHA-256 十六进制；无请求体时为 SHA256("")</li>
 * </ul>
 * 签名为：{@code hex(HMAC-SHA256(secret, canonicalString))}。
 * <p>
 * 服务端默认允许的时间戳窗口为 ±5 分钟，超过即判定为过期/重放攻击。
 *
 * @author playmore
 */
public final class HmacAuth {

    /** HMAC 算法。 */
    public static final String ALGORITHM = "HmacSHA256";

    /** 默认时间戳窗口：5 分钟。 */
    public static final long DEFAULT_TIMESTAMP_WINDOW_MS = 5 * 60 * 1000L;

    private HmacAuth() {
    }

    /**
     * 生成 HMAC-SHA256 签名（十六进制小写）。
     *
     * @param secret    共享密钥
     * @param method    HTTP 方法
     * @param path      请求路径
     * @param timestamp 客户端时间戳（Unix 毫秒）
     * @param body      请求体字节数组，可为空
     * @return 十六进制签名
     */
    public static String sign(String secret, String method, String path, long timestamp, byte[] body) {
        return sign(secret, method, path, timestamp, body, null);
    }

    /**
     * 生成 HMAC-SHA256 签名（带 nonce，十六进制小写）。
     * <p>
     * nonce 追加进 canonical string 参与签名（nonce 不被签名绑定则防重放形同虚设：
     * 攻击者可换一个 nonce 重放同一签名+body）。nonce 为 null/空时退化为旧格式，签名结果
     * 与旧版 {@link #sign(String, String, String, long, byte[])} 完全一致（向后兼容）。
     *
     * @param nonce     一次性随机串（建议 UUID），null/空表示不带 nonce（旧格式）
     */
    public static String sign(String secret, String method, String path, long timestamp, byte[] body, String nonce) {
        String canonical = buildCanonicalString(method, path, timestamp, body, nonce);
        return hmacHex(secret, canonical);
    }

    /**
     * 校验 HMAC-SHA256 签名，使用默认 ±5 分钟时间戳窗口。
     *
     * @param secret    共享密钥
     * @param method    HTTP 方法
     * @param path      请求路径
     * @param timestamp 客户端时间戳（Unix 毫秒）
     * @param body      请求体字节数组，可为空
     * @param signature 待校验的签名
     * @return 签名有效且时间戳在窗口内返回 true
     */
    public static boolean verify(String secret, String method, String path, long timestamp, byte[] body,
                                 String signature) {
        return verify(secret, method, path, timestamp, body, signature, null, DEFAULT_TIMESTAMP_WINDOW_MS);
    }

    /**
     * 校验 HMAC-SHA256 签名，可指定时间戳窗口。
     *
     * @param secret             共享密钥
     * @param method             HTTP 方法
     * @param path               请求路径
     * @param timestamp          客户端时间戳（Unix 毫秒）
     * @param body               请求体字节数组，可为空
     * @param signature          待校验的签名
     * @param timestampWindowMs  时间戳允许偏差（毫秒）
     * @return 签名有效且时间戳在窗口内返回 true
     */
    public static boolean verify(String secret, String method, String path, long timestamp, byte[] body,
                                 String signature, long timestampWindowMs) {
        return verify(secret, method, path, timestamp, body, signature, null, timestampWindowMs);
    }

    /**
     * 校验带 nonce 的 HMAC-SHA256 签名，使用默认时间戳窗口。
     * <p>
     * 时间窗只限制「签名何时过期」，窗内同一签名仍可重复提交（安全审计 issue 5）；
     * 防重放由调用方在验签通过后配合一次性 nonce 缓存完成（nonce 已被签名绑定，
     * 无法替换 nonce 重放）。推荐运维接口一律走本重载 + nonce 一次性校验。
     *
     * @param nonce 客户端一次性随机串（与签名时相同）
     */
    public static boolean verify(String secret, String method, String path, long timestamp, byte[] body,
                                 String signature, String nonce) {
        return verify(secret, method, path, timestamp, body, signature, nonce, DEFAULT_TIMESTAMP_WINDOW_MS);
    }

    /**
     * 校验带 nonce 的 HMAC-SHA256 签名，可指定时间戳窗口。
     */
    public static boolean verify(String secret, String method, String path, long timestamp, byte[] body,
                                 String signature, String nonce, long timestampWindowMs) {
        if (secret == null || signature == null) {
            return false;
        }
        if (timestampWindowMs <= 0) {
            timestampWindowMs = DEFAULT_TIMESTAMP_WINDOW_MS;
        }
        long now = System.currentTimeMillis();
        if (Math.abs(now - timestamp) > timestampWindowMs) {
            return false;
        }
        String expected = sign(secret, method, path, timestamp, body, nonce);
        return constantTimeEquals(expected, signature);
    }

    private static String buildCanonicalString(String method, String path, long timestamp, byte[] body, String nonce) {
        String bodyHash = sha256Hex(body);
        String canonical = method.toUpperCase() + "\n" + path + "\n" + timestamp + "\n" + bodyHash;
        if (nonce == null || nonce.isEmpty()) {
            return canonical;
        }
        return canonical + "\n" + nonce;
    }

    /**
     * 凭据短指纹（日志安全展示用，安全审计 issue 3）。
     * <p>
     * 完整 token / 密码 / 哈希禁止进入日志、trace、指标与错误响应；
     * 需要关联排查时用不可逆短指纹替代：{@code SHA-256(secret) 前 8 位十六进制}。
     * 同一凭据指纹恒定可关联，截获日志也无法还原原文（SHA-256 抗原像）。
     *
     * @param secret 凭据原文（token/密码/哈希等），null/空返回 "&lt;empty&gt;"
     * @return 形如 {@code a1b2c3d4} 的短指纹
     */
    public static String fingerprint(String secret) {
        if (secret == null || secret.isEmpty()) {
            return "<empty>";
        }
        return sha256Hex(secret.getBytes(StandardCharsets.UTF_8)).substring(0, 8);
    }

    private static String sha256Hex(byte[] data) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(data != null ? data : new byte[0]);
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm not available", e);
        }
    }

    private static String hmacHex(String secret, String data) {
        try {
            Mac mac = Mac.getInstance(ALGORITHM);
            SecretKeySpec keySpec = new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), ALGORITHM);
            mac.init(keySpec);
            byte[] result = mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(result);
        } catch (Exception e) {
            throw new IllegalStateException("HMAC-SHA256 computation failed", e);
        }
    }

    private static boolean constantTimeEquals(String a, String b) {
        if (a == null || b == null) {
            return false;
        }
        byte[] aBytes = a.getBytes(StandardCharsets.UTF_8);
        byte[] bBytes = b.getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(aBytes, bBytes);
    }
}
