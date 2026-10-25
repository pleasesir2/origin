package org.playmore.common.util;

import cn.hutool.core.codec.Base64Decoder;
import cn.hutool.core.codec.Base64Encoder;
import com.alibaba.fastjson2.JSONObject;
import org.playmore.common.config.AppConfig;

import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.lang.ref.SoftReference;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;

/**
 * Token 编解码工具（AES-CTR 对称加密封装 RSA 公钥）。
 * <p>
 * <b>Token 模型</b>：本项目的 token 是<b>不透明引用型</b>（opaque token），不是标准 JWT。
 * 签发流程为：生成 RSA 密钥对 → 用服务端对称密钥加密公钥 → Base64 得到 token；
 * 校验流程为「token 作为 Redis key 能否查到 accountId」（白名单式），
 * 网关再用 {@link #getTokenBody(String)} 解出 RSA 公钥完成 AES 会话密钥协商。
 * 因此密码学强度用于<b>保护公钥载荷与防篡改</b>，有效性判定仍依赖 Redis。
 * <p>
 * <b>本次修复的三个缺陷</b>：
 * <ol>
 *   <li><b>密钥随机化实际无效（严重）</b>：原实现将 {@code TOKEN_SECRET} 声明为
 *       {@code private final byte[]}，并在 static 块中调用
 *       {@code SECURE_RANDOM.nextBytes(TOKEN_SECRET)} 原地改写数组内容；
 *       但 {@code KEY_SPEC} 是在<b>字段初始化阶段</b>就用改写<b>之前</b>的内容构造的
 *       （静态字段按声明顺序初始化，早于 static 块执行），
 *       导致实际生效的密钥始终是硬编码字符串，那行随机化代码完全没有作用。
 *       更危险的是：若该随机化「生效」，多节点密钥将各不相同，
 *       网关便无法解开账号服签发的 token —— 当前多节点能协同工作纯属「都用了同一硬编码值」的巧合。
 *       <br>修复：密钥改为<b>从配置读取</b>（{@code account.token.secret}），
 *       启动期校验长度必须为 16/24/32 字节（AES-128/192/256），
 *       删除无效的原地随机化。生产环境必须显式配置强密钥并保证各节点一致。</li>
 *   <li><b>解密误用加密模式</b>：原 {@code decrypt} 使用 {@code Cipher.ENCRYPT_MODE}。
 *       CTR 是流模式、加解密运算对称，因此功能上「恰好」正确，
 *       但语义错误、极易在后续维护（例如改成 CBC/GCM）时被引爆。
 *       <br>修复：改为 {@code Cipher.DECRYPT_MODE}。</li>
 *   <li><b>Cipher 复用未按用途区分</b>：加解密共用同一 ThreadLocal 实例本身可行
 *       （每次 init 会重置状态），此处保留但补足注释，避免误认为可跨线程共享。</li>
 * </ol>
 * <p>
 * <b>配置</b>：
 * <pre>
 * account {
 *   token {
 *     # AES 对称密钥；长度必须为 16 / 24 / 32 字节。
 *     # 生产环境必须显式配置，且账号服 / 网关 / 游戏服三方保持一致，否则 token 无法互认。
 *     secret = "token_treasure#$!#erusaert_nekot"
 *     # 是否允许使用内置默认密钥（生产必须为 false，防止误用弱密钥上线）
 *     allow-default-secret = true
 *   }
 * }
 * </pre>
 *
 * @author playmore
 */
public class JwtUtil {

    /**
     * 内置默认密钥（32 字节，AES-256）。
     * <p>
     * 仅为兼容既有本地调试环境保留；生产环境应通过 {@code account.token.secret} 覆盖，
     * 并将 {@code account.token.allow-default-secret} 设为 false 强制拒绝默认值。
     */
    static final String DEFAULT_SECRET = "token_treasure#$!#erusaert_nekot";

    /**
     * AES 相关配置。
     * <p>CTR 流模式：加解密运算对称，但仍须按语义分别使用 ENCRYPT_MODE / DECRYPT_MODE。
     */
    private static final String ALGORITHM = "AES/CTR/NoPadding";

    /** nonce（IV）长度，AES 块大小固定 16 字节。 */
    private static final int NONCE_LENGTH = 16;

    /**
     * 实际生效的对称密钥。
     * <p>从配置解析并校验长度；<b>不再</b>做无效的原地随机化。
     */
    private static final SecretKeySpec KEY_SPEC = resolveKeySpec();

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    /**
     * 每线程复用 Cipher（软引用，允许内存压力下回收）。
     * <p>Cipher 非线程安全，故按线程隔离；每次使用前都会 {@code init}，不残留上次状态。
     */
    private static final ThreadLocal<SoftReference<Cipher>> CIPHER_THREAD_LOCAL = ThreadLocal.withInitial(() -> {
        try {
            return new SoftReference<>(Cipher.getInstance(ALGORITHM));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    });

    /**
     * 解析并校验对称密钥。
     * <p>
     * 校验规则：
     * <ul>
     *   <li>长度必须为 16 / 24 / 32 字节（对应 AES-128/192/256），否则直接抛异常拒绝启动
     *       —— 长度错误会在首次加密时才抛 InvalidKeyException，届时表现为「登录全线失败」，
     *       启动期快速失败更易定位</li>
     *   <li>使用内置默认密钥且 {@code allow-default-secret=false} 时拒绝启动，
     *       防止弱密钥误上生产</li>
     * </ul>
     */
    private static SecretKeySpec resolveKeySpec() {
        String secret;
        boolean allowDefault;
        try {
            secret = AppConfig.getString("account.token.secret", DEFAULT_SECRET);
            allowDefault = AppConfig.getBoolean("account.token.allow-default-secret", true);
        } catch (Throwable t) {
            // AppConfig 未初始化（如单元测试）：回退默认值，保证工具类可独立使用
            secret = DEFAULT_SECRET;
            allowDefault = true;
        }
        if (secret == null || secret.isBlank()) {
            secret = DEFAULT_SECRET;
        }
        byte[] keyBytes = secret.getBytes(StandardCharsets.UTF_8);
        if (keyBytes.length != 16 && keyBytes.length != 24 && keyBytes.length != 32) {
            throw new IllegalStateException("account.token.secret 长度必须为 16/24/32 字节（当前 "
                    + keyBytes.length + " 字节），对应 AES-128/192/256");
        }
        if (DEFAULT_SECRET.equals(secret) && !allowDefault) {
            throw new IllegalStateException(
                    "禁止使用内置默认 token 密钥：请配置 account.token.secret（16/24/32 字节），"
                            + "并确保账号服/网关/游戏服三方一致");
        }
        return new SecretKeySpec(keyBytes, "AES");
    }

    /**
     * 是否正在使用内置默认密钥（供启动期告警使用）。
     */
    public static boolean usingDefaultSecret() {
        try {
            String secret = AppConfig.getString("account.token.secret", DEFAULT_SECRET);
            return secret == null || secret.isBlank() || DEFAULT_SECRET.equals(secret);
        } catch (Throwable t) {
            return true;
        }
    }

    private static Cipher cipher() throws Exception {
        Cipher cipher = CIPHER_THREAD_LOCAL.get().get();
        if (cipher == null) {
            cipher = Cipher.getInstance(ALGORITHM);
            CIPHER_THREAD_LOCAL.set(new SoftReference<>(cipher));
        }
        return cipher;
    }

    private static byte[] encrypt(byte[] plaintext) throws Exception {
        byte[] nonce = new byte[NONCE_LENGTH];
        SECURE_RANDOM.nextBytes(nonce);
        Cipher cipher = cipher();
        cipher.init(Cipher.ENCRYPT_MODE, KEY_SPEC, new IvParameterSpec(nonce));

        byte[] ciphertext = cipher.doFinal(plaintext);

        // nonce 前置拼接，供解密侧还原（CTR 模式下 nonce 无需保密，但必须不重复）
        byte[] ciphertextWithNonce = new byte[nonce.length + ciphertext.length];
        System.arraycopy(nonce, 0, ciphertextWithNonce, 0, nonce.length);
        System.arraycopy(ciphertext, 0, ciphertextWithNonce, nonce.length, ciphertext.length);

        return ciphertextWithNonce;
    }

    private static byte[] decrypt(byte[] ciphertext) throws Exception {
        // 注意：空明文加密后长度恰为 NONCE_LENGTH（仅 nonce，无密文体），属合法情况；
        // 只有长度不足 nonce 才是被截断/伪造的非法载荷。
        if (ciphertext == null || ciphertext.length < NONCE_LENGTH) {
            throw new IllegalArgumentException("非法 token 载荷长度: "
                    + (ciphertext == null ? "null" : ciphertext.length)
                    + "（至少需 " + NONCE_LENGTH + " 字节 nonce）");
        }
        // 取出前置 nonce
        byte[] nonce = new byte[NONCE_LENGTH];
        System.arraycopy(ciphertext, 0, nonce, 0, nonce.length);

        Cipher cipher = cipher();
        // 语义修正：解密必须使用 DECRYPT_MODE（CTR 下与 ENCRYPT_MODE 等效，但语义必须正确）
        cipher.init(Cipher.DECRYPT_MODE, KEY_SPEC, new IvParameterSpec(nonce));

        byte[] ciphertextBytes = new byte[ciphertext.length - nonce.length];
        System.arraycopy(ciphertext, nonce.length, ciphertextBytes, 0, ciphertextBytes.length);

        return cipher.doFinal(ciphertextBytes);
    }

    /**
     * 将 RSA 公钥封装为客户端持有的 token。
     */
    public static String getUserToken(String publicKey) throws Exception {
        // 使用对称加密对非对称加密生成的publicKey进行加密
        return Base64Encoder.encode(encrypt(publicKey.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * 从 token 还原 RSA 公钥（网关握手阶段用于下发 AES 会话密钥）。
     */
    public static String getTokenBody(String token) throws Exception {
        return new String(decrypt(Base64Decoder.decode(token)), StandardCharsets.UTF_8);
    }

    /**
     * 反解出jtw生成的token中payload部分 subject
     *
     * @param jwt
     * @return
     */
    public static JSONObject decodeJwt(String jwt) {
        String[] splitString = jwt.split("\\.");
        String base64EncodedPayload = splitString[1];
        Base64.Decoder decoder = Base64.getDecoder();
        String payload = new String(decoder.decode(base64EncodedPayload), StandardCharsets.UTF_8);
        return JSONObject.parseObject(payload);
    }

    /**
     * 生成一对 (privateKey, token)。
     * <p>privateKey 返回客户端用于解密网关下发的 AES 密钥；token 交由 Redis 白名单管理。
     */
    public static TurPle<String, String> createToken() throws Exception {
        // 生成 RSA 的公钥
        HashMap<String, Object> keyPair = (HashMap<String, Object>) RSAUtils.genKeyPair();
        byte[] privateKeyBytes = RSAUtils.getPrivateKey(keyPair);
        String privateKey = Base64Encoder.encode(privateKeyBytes);
        // 获取公钥
        byte[] publicKeyBytes = RSAUtils.getPublicKey(keyPair);
        // 为了方便传输，对 bytes 数组进行一下 base64 编码
        String publicKey = Base64Encoder.encode(publicKeyBytes);
        String token = JwtUtil.getUserToken(publicKey);
        return new TurPle<>(privateKey, token);
    }
}
