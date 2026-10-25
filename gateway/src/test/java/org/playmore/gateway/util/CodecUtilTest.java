package org.playmore.gateway.util;

import cn.hutool.crypto.CryptoException;
import org.junit.Test;

import javax.crypto.spec.SecretKeySpec;
import java.security.SecureRandom;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * AES-GCM AAD（防重放方案 A）的行为验证。
 * <p>
 * 核心目标：上行帧 seq 明文传输但被 GCM 认证标签覆盖——
 * <ul>
 *   <li>同 AAD 加解密：成功（正常路径）；</li>
 *   <li>篡改 AAD 解密：认证失败（攻击者改帧头 seq 绕过的路径被关死）；</li>
 *   <li>无 AAD 密文用带 AAD 解密（反之亦然）：认证失败（新旧格式不可混淆）；</li>
 *   <li>旧格式（无 AAD）向后兼容：下行随机 nonce 路径不受影响。</li>
 * </ul>
 *
 * @author playmore
 */
public class CodecUtilTest {

    private static final SecureRandom RANDOM = new SecureRandom();

    private static SecretKeySpec key() {
        byte[] raw = new byte[16];
        RANDOM.nextBytes(raw);
        return new SecretKeySpec(raw, "AES");
    }

    /** seq → 8 字节大端（与 GateNetComponent.seqToAad 同构） */
    private static byte[] seq(long v) {
        return new byte[]{
                (byte) (v >>> 56), (byte) (v >>> 48), (byte) (v >>> 40), (byte) (v >>> 32),
                (byte) (v >>> 24), (byte) (v >>> 16), (byte) (v >>> 8), (byte) v};
    }

    private static byte[] plain(int len) {
        byte[] p = new byte[len];
        RANDOM.nextBytes(p);
        return p;
    }

    @Test
    public void sameAadRoundTripShouldSucceed() {
        SecretKeySpec key = key();
        byte[] plain = plain(100);
        byte[] cipher = CodecUtil.encrypt(plain, key, seq(1));
        byte[] decrypted = CodecUtil.decrypt(cipher, key, seq(1));
        assertArrayEquals(plain, decrypted);
    }

    @Test
    public void tamperedAadShouldFailAuthentication() {
        SecretKeySpec key = key();
        byte[] plain = plain(64);
        byte[] cipher = CodecUtil.encrypt(plain, key, seq(1));
        // 解密方用不同 seq（帧头被篡改的场景）：必须认证失败
        assertThrows(CryptoException.class, () -> CodecUtil.decrypt(cipher, key, seq(2)));
    }

    @Test
    public void aadCiphertextMustNotDecryptWithoutAad() {
        SecretKeySpec key = key();
        byte[] plain = plain(64);
        byte[] cipher = CodecUtil.encrypt(plain, key, seq(1));
        // 带 AAD 的密文用无 AAD 路径解密：tag 覆盖范围不一致，必须失败
        assertThrows(CryptoException.class, () -> CodecUtil.decrypt(cipher, key));
    }

    @Test
    public void legacyNoAadRoundTripShouldStayCompatible() {
        SecretKeySpec key = key();
        byte[] plain = plain(64);
        // 旧格式（下行随机 nonce 路径）：无 AAD，加解密必须保持兼容
        byte[] cipher = CodecUtil.encrypt(plain, key);
        byte[] decrypted = CodecUtil.decrypt(cipher, key);
        assertArrayEquals(plain, decrypted);
    }

    @Test
    public void sameSeqDifferentKeyShouldFail() {
        SecretKeySpec keyA = key();
        SecretKeySpec keyB = key();
        byte[] plain = plain(32);
        byte[] cipher = CodecUtil.encrypt(plain, keyA, seq(1));
        assertThrows(CryptoException.class, () -> CodecUtil.decrypt(cipher, keyB, seq(1)));
    }

    @Test
    public void nonceMustBeRandomPerEncryption() {
        SecretKeySpec key = key();
        byte[] plain = plain(32);
        // GCM 随机 nonce：同明文两次加密的密文必须不同（防泄露确定性）
        byte[] c1 = CodecUtil.encrypt(plain, key, seq(1));
        byte[] c2 = CodecUtil.encrypt(plain, key, seq(1));
        assertNotEquals(c1.length, 0);
        assertTrue(java.util.Arrays.equals(c1, c1));
        boolean same = java.util.Arrays.equals(c1, c2);
        assertEquals(false, same);
    }
}
