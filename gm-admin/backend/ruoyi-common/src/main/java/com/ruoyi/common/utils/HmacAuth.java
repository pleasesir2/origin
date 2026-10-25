package com.ruoyi.common.utils;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * HMAC-SHA256 请求签名工具。
 * <p>
 * 与 account 服 {@code org.playmore.common.crypto.HmacAuth} 保持算法对齐，
 * 用于 ruoyi 后端以安全方式调用 account 服的高危管理接口（如 /groovy/execute）。
 * <p>
 * 规范字符串：
 * <pre>
 * METHOD + "\n" + PATH + "\n" + TIMESTAMP + "\n" + SHA256(BODY) [+ "\n" + NONCE]
 * </pre>
 * 签名为：hex(HMAC-SHA256(secret, canonicalString))。
 *
 * @author playmore
 */
public final class HmacAuth {

    private static final String ALGORITHM = "HmacSHA256";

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

    private static String buildCanonicalString(String method, String path, long timestamp, byte[] body, String nonce) {
        String bodyHash = sha256Hex(body);
        String canonical = method.toUpperCase() + "\n" + path + "\n" + timestamp + "\n" + bodyHash;
        if (nonce == null || nonce.isEmpty()) {
            return canonical;
        }
        return canonical + "\n" + nonce;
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
}
