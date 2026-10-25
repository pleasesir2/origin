package org.playmore.gateway.util;

import cn.hutool.crypto.CryptoException;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;

/**
 * 编解码工具类
 * <p>
 * 提供 AES-128-GCM 对称加解密功能，供 GateNetComponent 和 VertxWebSocketServer 使用。
 * <p>
 * <b>线程安全设计（消灭共享状态，而非保护共享状态）</b>：
 * 原实现每连接持有一个 hutool {@code AES} 实例，被上行解密（WebSocket event-loop）与
 * 下行加密（gRPC 回调 event-loop）两个不同线程并发使用。hutool 的 {@code setIv()} 是
 * 锁外 setter，存在 {@code A.setIv(ivA) → B.setIv(ivB) → A.encrypt} 的竞态；且其内部锁
 * 全程持有，跨 event-loop 互相等待被串行化放大。
 * <p>
 * 根因是 hutool {@code SymmetricCrypto} 把 IV 存成实例字段，而 JCA 设计中 IV/nonce 本就可以
 * 作为 {@code Cipher.init()} 的入参——<b>nonce 天生该是方法局部量</b>。因此本类：
 * <ul>
 *   <li>密钥为连接级<b>不可变</b> {@link SecretKeySpec}（无跨线程可变状态）；</li>
 *   <li>nonce 是方法局部量，加密时 {@link SecureRandom} 现生成；</li>
 *   <li>{@link Cipher} 经 {@link ThreadLocal} 每线程私有复用（加解密只发生在固定且常驻的
 *       Vert.x event-loop 线程上），{@code getInstance} 每线程仅一次，每次调用只剩
 *       {@code init + doFinal}；每次 {@code init} 重置全部状态，线程内串行复用是 JCA
 *       文档明确支持的用法。</li>
 * </ul>
 * <b>密文格式</b>：{@code nonce(12 字节) ‖ 密文 ‖ tag(16 字节)}——GCM 自带 128bit 认证标签，
 * bit-flipping 篡改会直接解密失败（{@code AEADBadTagException}），修复原 CBC 无 MAC 的结构性缺陷。
 *
 * @author Administrator
 */
public class CodecUtil {

    /** AES-128-GCM，无 padding（流式认证加密）。 */
    private static final String ALGORITHM = "AES/GCM/NoPadding";

    /** GCM 推荐 nonce 长度（字节），96bit 全熵，无字符集折扣。 */
    private static final int NONCE_LENGTH = 12;

    /** 最小完整密文帧长度（字节）：nonce(12) + tag(16)，空明文场景；帧校验用 */
    public static final int MIN_CIPHER_FRAME = NONCE_LENGTH + 16;

    /** GCM 认证标签长度（bit）。 */
    private static final int TAG_LENGTH_BITS = 128;

    /** nonce 生成随机源（加密侧）。 */
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    /**
     * 每线程复用 Cipher（加解密只发生在固定且常驻的 event-loop 线程上，
     * ThreadLocal 复用使 {@code getInstance} 每线程仅发生一次，零 GC 增量）。
     */
    private static final ThreadLocal<Cipher> CIPHER = ThreadLocal.withInitial(() -> {
        try {
            return Cipher.getInstance(ALGORITHM);
        } catch (GeneralSecurityException e) {
            throw new CryptoException(e);
        }
    });

    /**
     * 对消息解密。
     * <p>密文格式：{@code nonce(12) ‖ 密文 ‖ tag(16)}。
     *
     * @param body 完整密文帧（nonce 前置）
     * @param key  连接级 AES 会话密钥
     * @return 明文
     */
    public static byte[] decrypt(byte[] body, SecretKeySpec key) {
        return decrypt(body, key, null);
    }

    /**
     * 对消息解密（带 AAD）。
     * <p>
     * AAD（additional authenticated data）：明文参与认证标签计算但不被加密。
     * 上行帧的防重放序号 seq 以 AAD 绑定——篡改 seq 会导致 tag 校验失败
     * （{@code AEADBadTagException}），原样重放则 seq 不再递增被网关拒收，
     * 二者合力关死「同一密文帧重放」通道（安全审计 issue 5）。
     *
     * @param body 完整密文帧（nonce 前置）
     * @param key  连接级 AES 会话密钥
     * @param aad  认证附加数据（如 seq 的 8 字节大端表示）；null/空表示无 AAD（旧格式）
     * @return 明文
     */
    public static byte[] decrypt(byte[] body, SecretKeySpec key, byte[] aad) {
        if (body == null || body.length <= NONCE_LENGTH) {
            throw new CryptoException("密文长度非法，无法拆出 nonce: {}",
                    body == null ? -1 : body.length);
        }
        byte[] nonce = new byte[NONCE_LENGTH];
        byte[] data = new byte[body.length - NONCE_LENGTH];
        // 把 body 分割成 nonce 和 密文‖tag
        System.arraycopy(body, 0, nonce, 0, NONCE_LENGTH);
        System.arraycopy(body, NONCE_LENGTH, data, 0, data.length);
        return doCipher(Cipher.DECRYPT_MODE, key, nonce, data, aad);
    }

    /**
     * 对消息加密。
     * <p>输出格式：{@code nonce(12) ‖ 密文 ‖ tag(16)}。
     *
     * @param body 明文
     * @param key  连接级 AES 会话密钥
     * @return nonce 前置的完整密文帧
     */
    public static byte[] encrypt(byte[] body, SecretKeySpec key) {
        return encrypt(body, key, null);
    }

    /**
     * 对消息加密（带 AAD，见 {@link #decrypt(byte[], SecretKeySpec, byte[])}）。
     *
     * @param aad 认证附加数据；null/空表示无 AAD（旧格式，下行随机 nonce 路径使用）
     */
    public static byte[] encrypt(byte[] body, SecretKeySpec key, byte[] aad) {
        byte[] nonce = new byte[NONCE_LENGTH];
        SECURE_RANDOM.nextBytes(nonce);
        // doFinal 返回 密文‖tag（tag 尾置）
        byte[] data = doCipher(Cipher.ENCRYPT_MODE, key, nonce, body, aad);
        return join(nonce, data);
    }

    /**
     * 执行一次 GCM 加/解密。nonce 作为 {@code init} 参数（方法局部量），
     * 每次 {@code init} 重置 Cipher 全部状态。
     */
    private static byte[] doCipher(int mode, SecretKeySpec key, byte[] nonce, byte[] data, byte[] aad) {
        try {
            Cipher cipher = CIPHER.get();
            cipher.init(mode, key, new GCMParameterSpec(TAG_LENGTH_BITS, nonce));
            if (aad != null && aad.length > 0) {
                // init 之后、doFinal 之前注入 AAD（JCA 契约）；每次 init 重置状态，可安全复用
                cipher.updateAAD(aad);
            }
            return cipher.doFinal(data);
        } catch (GeneralSecurityException e) {
            // 与原 hutool 异常语义一致：包装为 CryptoException（RuntimeException），
            // 调用方已有 catch(Exception) 兜底行为不变
            throw new CryptoException(e);
        }
    }

    public static byte[] join(byte[] bs1, byte[] bs2) {
        byte[] r = new byte[bs1.length + bs2.length];
        System.arraycopy(bs1, 0, r, 0, bs1.length);
        System.arraycopy(bs2, 0, r, bs1.length, bs2.length);
        return r;
    }
}
