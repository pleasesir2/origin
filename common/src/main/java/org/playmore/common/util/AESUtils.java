package org.playmore.common.util;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import javax.crypto.*;
import javax.crypto.spec.SecretKeySpec;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;

/**
 * @ClassName AESUtils
 * @Description: 类描述
 * @Author: Administrator
 * @CreateDate: 2025/8/28 23:33
 * @UpdateUser: 更新人
 * @UpdateDate: 2025/8/28 23:33
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
public class AESUtils {

    private static final Logger log = LogManager.getLogger(AESUtils.class);

    /** 静态复用的密码学安全随机源（避免每次调用新建 SecureRandom）。 */
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    /**
     * 生成 AES-128 会话密钥（16 随机字节）。
     * <p>替代原 {@code createSecret()}（hutool {@code RandomUtil.randomString(16)}，
     * 底层 ThreadLocalRandom 非密码学安全，且字符集折扣使实际熵仅 ~2^80）。
     * 16 字节 SecureRandom 输出为全熵 2^128。
     */
    public static byte[] createSecretBytes() {
        byte[] keyBytes = new byte[16];
        SECURE_RANDOM.nextBytes(keyBytes);
        return keyBytes;
    }

    public static byte[] decode(String secret, byte[] content) {
        try {
            SecretKey key = generateKey(secret);
            Cipher cipher = Cipher.getInstance("AES/CBC/PKCS5Padding");
            cipher.init(Cipher.DECRYPT_MODE, key);
            return cipher.doFinal(content);
        } catch (NoSuchAlgorithmException | NoSuchPaddingException | InvalidKeyException | IllegalBlockSizeException |
                 BadPaddingException e) {
            log.error("AES failure", e);
        }
        return null;
    }

    public static byte[] encode(String secret, byte[] content) {
        try {
            SecretKey key = generateKey(secret);
            Cipher cipher = Cipher.getInstance("AES/CBC/PKCS5Padding");
            cipher.init(Cipher.ENCRYPT_MODE, key);
            return cipher.doFinal(content);
        } catch (NoSuchAlgorithmException | NoSuchPaddingException | InvalidKeyException | IllegalBlockSizeException |
                 BadPaddingException e) {
            log.error("AES failure", e);
        }
        return null;
    }

    public static SecretKey generateKey(String secret) throws NoSuchAlgorithmException {
        KeyGenerator keyGen = KeyGenerator.getInstance("AES");
        SecureRandom secureRandom = SecureRandom.getInstance("SHA1PRNG");
        secureRandom.setSeed(secret.getBytes());
        keyGen.init(128, secureRandom);
        SecretKey originalKey = keyGen.generateKey();
        byte[] raw = originalKey.getEncoded();
        return new SecretKeySpec(raw, "AES");
    }
}
