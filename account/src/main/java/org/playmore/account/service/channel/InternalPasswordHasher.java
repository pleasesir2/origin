package org.playmore.account.service.channel;

import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.spec.InvalidKeySpecException;
import java.util.Base64;

/**
 * 内网渠道账号密码哈希工具（PBKDF2-HMAC-SHA256，JDK 内置零新依赖）。
 * <p>
 * 存储格式（单字段 {@code passwordHash}，{@code $} 分隔）：
 * <pre>pbkdf2-sha256$迭代次数$base64(salt)$base64(hash)</pre>
 * <ul>
 *   <li>每账号独立 16 字节随机盐（{@link SecureRandom}），相同密码不同账号哈希不同</li>
 *   <li>慢哈希 + 恒定时间比较（{@link MessageDigest#isEqual}），抗离线爆破与时序侧信道</li>
 *   <li>迭代次数随哈希存储，后续可平滑升级成本</li>
 * </ul>
 *
 * @author playmore
 */
final class InternalPasswordHasher {

    private static final String ALGORITHM = "PBKDF2WithHmacSHA256";
    private static final String PREFIX = "pbkdf2-sha256";
    /** 迭代次数（内网调试渠道，取成本与强度的平衡值） */
    private static final int ITERATIONS = 60_000;
    private static final int SALT_BYTES = 16;
    private static final int KEY_BITS = 256;

    private static final SecureRandom RANDOM = new SecureRandom();

    private InternalPasswordHasher() {
    }

    /**
     * 计算密码哈希（注册时调用，结果存入账号文档 {@code passwordHash} 字段）。
     */
    static String hash(String password) {
        byte[] salt = new byte[SALT_BYTES];
        RANDOM.nextBytes(salt);
        byte[] dk = pbkdf2(password, salt, ITERATIONS);
        Base64.Encoder b64 = Base64.getEncoder();
        return PREFIX + "$" + ITERATIONS + "$" + b64.encodeToString(salt) + "$" + b64.encodeToString(dk);
    }

    /**
     * 校验密码与存储哈希是否匹配（登录时调用）。
     * <p>格式非法 / 参数异常一律返回 false（fail-safe，不抛异常给调用方统一按鉴权失败处理）。
     */
    static boolean verify(String password, String stored) {
        if (password == null || stored == null) {
            return false;
        }
        String[] parts = stored.split("\\$");
        if (parts.length != 4 || !PREFIX.equals(parts[0])) {
            return false;
        }
        try {
            int iterations = Integer.parseInt(parts[1]);
            if (iterations <= 0) {
                return false;
            }
            byte[] salt = Base64.getDecoder().decode(parts[2]);
            byte[] expected = Base64.getDecoder().decode(parts[3]);
            byte[] actual = pbkdf2(password, salt, iterations);
            return MessageDigest.isEqual(expected, actual);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static byte[] pbkdf2(String password, byte[] salt, int iterations) {
        try {
            PBEKeySpec spec = new PBEKeySpec(
                    password.toCharArray(), salt, iterations, KEY_BITS);
            try {
                return SecretKeyFactory.getInstance(ALGORITHM).generateSecret(spec).getEncoded();
            } finally {
                spec.clearPassword();
            }
        } catch (NoSuchAlgorithmException | InvalidKeySpecException e) {
            // JDK 必须内置 PBKDF2WithHmacSHA256；走到这里说明运行环境异常，快速失败
            throw new IllegalStateException("PBKDF2 哈希计算失败", e);
        }
    }
}
