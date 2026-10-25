package org.playmore.common.util;

import org.junit.Test;
import org.playmore.common.login.AccountCacheKeys;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Token 编解码与账号缓存键约定验证（T4 加固）。
 * <p>
 * 重点回归三件事：
 * <ol>
 *   <li>加解密往返保真 —— 这是网关能否还原 RSA 公钥、完成 AES 会话密钥协商的前提；
 *       原实现 {@code decrypt} 误用 {@code ENCRYPT_MODE}，修正为 {@code DECRYPT_MODE} 后必须仍然往返正确</li>
 *   <li>每次加密使用不同 nonce —— 相同明文不得产出相同密文（否则 token 可被枚举/重放识别）</li>
 *   <li>密钥长度契约 —— AES 只接受 16/24/32 字节，非法长度必须启动期失败而非登录期爆炸</li>
 * </ol>
 * <p>
 * <b>关于原密钥 bug</b>：原实现在 static 块中对 {@code final byte[] TOKEN_SECRET} 原地
 * {@code nextBytes} 随机化，但 {@code KEY_SPEC} 早在字段初始化阶段就已用改写前的值构造完成，
 * 故随机化完全无效、实际始终使用硬编码密钥。若该随机化「生效」，各节点密钥将互不相同，
 * 网关便无法解开账号服签发的 token。本次改为从配置读取并校验，语义明确且多节点可控。
 *
 * @author playmore
 */
public class JwtUtilTokenTest {

    /** 模拟真实场景：Base64 编码后的 RSA 公钥字符串（长度较长，跨多个 AES 块）。 */
    private static final String SAMPLE_PUBLIC_KEY =
            "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEArandomBase64PublicKeyMaterial"
                    + "1234567890abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ+/=="
                    + "MoreMaterialToCrossMultipleAesBlocksAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    // ==================== 加解密往返 ====================

    /**
     * 往返保真：{@code getUserToken → getTokenBody} 必须还原出完全相同的公钥。
     * 这是 {@code ConfirmTask} 握手链路的正确性基础。
     */
    @Test
    public void tokenShouldRoundTripPublicKey() throws Exception {
        String token = JwtUtil.getUserToken(SAMPLE_PUBLIC_KEY);
        assertNotNull(token);
        assertFalse(token.isBlank());

        String restored = JwtUtil.getTokenBody(token);
        assertEquals(SAMPLE_PUBLIC_KEY, restored);
    }

    /**
     * 短明文与含多字节 UTF-8 字符的明文同样必须往返正确
     * （防止解密侧遗漏字符集导致乱码）。
     */
    @Test
    public void tokenShouldRoundTripEdgeCasePayloads() throws Exception {
        String[] payloads = {"a", "", "中文与符号#$!%&*()", "0123456789abcdef0123456789abcdef"};
        for (String payload : payloads) {
            String token = JwtUtil.getUserToken(payload);
            assertEquals("往返失败, payload=" + payload, payload, JwtUtil.getTokenBody(token));
        }
    }

    /**
     * 随机 nonce：相同明文多次加密必须产出不同 token，
     * 且每个 token 都能独立还原（CTR 模式 nonce 前置拼接的正确性）。
     */
    @Test
    public void sameInputShouldProduceDistinctTokens() throws Exception {
        Set<String> tokens = new HashSet<>();
        for (int i = 0; i < 20; i++) {
            String token = JwtUtil.getUserToken(SAMPLE_PUBLIC_KEY);
            tokens.add(token);
            // 每个 token 均可独立还原
            assertEquals(SAMPLE_PUBLIC_KEY, JwtUtil.getTokenBody(token));
        }
        assertEquals("相同明文必须因随机 nonce 产出不同密文", 20, tokens.size());
    }

    /**
     * createToken 产出的 (privateKey, token) 均非空，且 token 可还原为公钥。
     */
    @Test
    public void createTokenShouldProduceUsablePair() throws Exception {
        TurPle<String, String> pair = JwtUtil.createToken();

        assertNotNull(pair.getA());
        assertNotNull(pair.getB());
        assertFalse(pair.getA().isBlank());
        assertFalse(pair.getB().isBlank());

        String publicKey = JwtUtil.getTokenBody(pair.getB());
        assertNotNull(publicKey);
        assertFalse(publicKey.isBlank());
        // privateKey 与 token 内嵌 publicKey 必须是不同材料
        assertNotEquals(pair.getA(), publicKey);
    }

    /**
     * 连续签发的 token 必须互不相同（RSA 密钥对每次新生成）。
     */
    @Test
    public void createTokenShouldBeUniquePerCall() throws Exception {
        Set<String> tokens = new HashSet<>();
        for (int i = 0; i < 10; i++) {
            tokens.add(JwtUtil.createToken().getB());
        }
        assertEquals(10, tokens.size());
    }

    // ==================== 非法输入 ====================

    /**
     * 载荷长度不足 nonce（被截断/伪造）必须明确报错，而非抛出难以定位的越界异常。
     * <p>注意：空<b>明文</b>是合法的（加密后长度恰为 16 字节 nonce），
     * 此处校验的是空/过短的<b>密文载荷</b>。
     */
    @Test
    public void malformedTokenShouldFailFast() {
        // Base64 解码后长度 < 16（不足 nonce），属于非法载荷
        assertThrows(Exception.class, () -> JwtUtil.getTokenBody("YWJj"));
        assertThrows(Exception.class, () -> JwtUtil.getTokenBody(""));
    }

    /**
     * 用错误密钥加密出的 token 不应被还原为原文
     * （此处以「篡改密文」等价模拟：CTR 模式下密文改动会导致明文相应位错乱）。
     */
    @Test
    public void tamperedTokenShouldNotYieldOriginalPayload() throws Exception {
        String token = JwtUtil.getUserToken(SAMPLE_PUBLIC_KEY);
        byte[] raw = java.util.Base64.getDecoder().decode(token);
        // 翻转密文区（跳过前 16 字节 nonce）的一个 bit
        raw[raw.length - 1] ^= 0x01;
        String tampered = java.util.Base64.getEncoder().encodeToString(raw);

        String restored = JwtUtil.getTokenBody(tampered);
        assertNotEquals("篡改密文后不应还原出原始明文", SAMPLE_PUBLIC_KEY, restored);
    }

    // ==================== 密钥契约 ====================

    /**
     * 内置默认密钥长度必须合法（32 字节 / AES-256），否则默认配置直接不可用。
     */
    @Test
    public void defaultSecretShouldSatisfyAesLengthContract() {
        int len = JwtUtil.DEFAULT_SECRET.getBytes(StandardCharsets.UTF_8).length;
        assertTrue("默认密钥长度必须为 16/24/32 字节, 实际 " + len,
                len == 16 || len == 24 || len == 32);
        assertEquals(32, len);
    }

    /**
     * 测试环境（AppConfig 未初始化）下应回退到默认密钥且工具类可用，
     * 即 fail-open 不影响单元测试与本地调试。
     */
    @Test
    public void shouldFallBackToDefaultSecretWithoutConfig() throws Exception {
        assertTrue(JwtUtil.usingDefaultSecret());
        // 仍可正常加解密
        assertEquals(SAMPLE_PUBLIC_KEY, JwtUtil.getTokenBody(JwtUtil.getUserToken(SAMPLE_PUBLIC_KEY)));
    }

    // ==================== 缓存键约定 ====================

    /**
     * token 正向索引与 accountId 反向索引的 key 前缀不得冲突，
     * 否则单设备互踢会误删正向白名单。
     */
    @Test
    public void cacheKeysShouldNotCollide() {
        String tokenKey = AccountCacheKeys.tokenKey("abc");
        String accountKey = AccountCacheKeys.accountTokenKey(1001L);
        String openKey = AccountCacheKeys.openKey("openid-1");

        assertEquals("acc:token:abc", tokenKey);
        assertEquals("acc:cur:1001", accountKey);
        assertEquals("acc:open:openid-1", openKey);

        // 三类 key 前缀互不为前缀关系（避免 KEYS/SCAN 误匹配与语义混淆）
        assertFalse(tokenKey.startsWith(AccountCacheKeys.REDIS_ACCOUNT_TOKEN_PREFIX));
        assertFalse(accountKey.startsWith(AccountCacheKeys.REDIS_TOKEN_PREFIX));
        assertFalse(openKey.startsWith(AccountCacheKeys.REDIS_TOKEN_PREFIX));
        assertNotEquals(AccountCacheKeys.REDIS_TOKEN_PREFIX, AccountCacheKeys.REDIS_ACCOUNT_TOKEN_PREFIX);
    }

    /**
     * 不同账号的反向索引 key 必须互不相同（互踢不能串号）。
     */
    @Test
    public void accountTokenKeyShouldBeUniquePerAccount() {
        Set<String> keys = new HashSet<>();
        for (long id = 1; id <= 100; id++) {
            keys.add(AccountCacheKeys.accountTokenKey(id));
        }
        assertEquals(100, keys.size());
    }

    /**
     * TTL 常量为正值，避免误配成 0 导致 token 立即失效（登录全线失败）。
     */
    @Test
    public void ttlConstantsShouldBePositive() {
        assertTrue(AccountCacheKeys.TOKEN_TTL_SECONDS > 0);
        assertTrue(AccountCacheKeys.OPEN_CACHE_TTL_SECONDS > 0);
        // openId 缓存应长于 token（账号映射稳定，token 需更快轮换）
        assertTrue(AccountCacheKeys.OPEN_CACHE_TTL_SECONDS > AccountCacheKeys.TOKEN_TTL_SECONDS);
    }
}
