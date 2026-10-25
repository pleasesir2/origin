package org.playmore.account.service;

import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.config.AppContext;
import org.playmore.api.redis.RedisManagerComponent;
import org.playmore.common.crypto.HmacAuth;

/**
 * 运维接口 nonce 一次性缓存（安全审计 issue 5：HMAC 时间窗内防重放）。
 * <p>
 * HMAC 验签只保证「签名未被篡改 + 时间戳在 ±5 分钟窗口内」，同一签名在窗口内
 * 可原样重复提交。本守卫在<b>验签通过后</b>对 nonce 做一次性消费
 * （Redis {@code SETNX} + TTL）：首次出现放行，重复出现拒绝。
 * <p>
 * nonce 已被 HMAC 签名绑定（见 {@link HmacAuth#sign(String, String, String, long, byte[], String)}
 * 的 canonical string），攻击者无法在不重算签名（无密钥）的前提下替换 nonce 重放。
 * <p>
 * 失败策略（fail-open + 告警，与项目 best-effort 风格一致）：
 * <ul>
 *   <li>Redis 未启用（本地调试）→ 放行；</li>
 *   <li>Redis 异常 → 放行 + error 日志（打挂 Redis 即可绕过防重放，但同时整个运维
 *       链路依赖的 Redis 均不可用，风险面等同）；</li>
 *   <li>nonce 重复 → 拒绝（这是唯一真正的拒绝路径）。</li>
 * </ul>
 *
 * @author playmore
 */
@Log4j2
public final class NonceReplayGuard {

    /** nonce 请求头名（三个运维路由共用：groovy / hotfix / 熔断） */
    public static final String HEADER_NONCE = "X-Auth-Nonce";

    /** nonce 长度约束：下限防可枚举的短随机串，上限防超长 key 攻击 Redis */
    public static final int NONCE_MIN_LENGTH = 16;
    public static final int NONCE_MAX_LENGTH = 128;

    /** Redis key 前缀 */
    private static final String NONCE_KEY_PREFIX = "auth:nonce:";

    /** 缓存 TTL：覆盖验签时间窗（±5 分钟 → 最长 10 分钟跨度）加时钟偏移余量 */
    private static final long NONCE_TTL_SECONDS = HmacAuth.DEFAULT_TIMESTAMP_WINDOW_MS / 1000 * 2 + 60;

    private NonceReplayGuard() {
    }

    /**
     * nonce 格式校验（长度约束；字符集不强制——nonce 已被签名覆盖，无需限制内容）。
     */
    public static boolean isInvalidFormat(String nonce) {
        return nonce == null || nonce.length() < NONCE_MIN_LENGTH || nonce.length() > NONCE_MAX_LENGTH;
    }

    /**
     * nonce 首次消费判定：true=首次出现（放行），false=窗口内重复（拒绝，疑似重放）。
     * <p>
     * 必须在 HMAC 验签<b>通过后</b>调用——先消费 nonce 再验签失败会浪费一次性 nonce，
     * 导致客户端合法重试被误判重放。
     */
    public static boolean notFirstUse(String nonce) {
        RedisManagerComponent redis;
        try {
            redis = AppContext.getBean(RedisManagerComponent.class);
        } catch (Exception e) {
            // 容器未就绪（极端时序）：视为不可用，走 fail-open
            log.error("nonce 校验获取 Redis 组件失败, fail-open, e: {}", e.getMessage());
            return false;
        }
        if (redis == null || !redis.isEnabled()) {
            // 本地调试：Redis 未启用，防重放退化为仅时间窗
            return false;
        }
        try {
            Boolean first = PmFuture.await(redis.setNxEx(NONCE_KEY_PREFIX + nonce, "1", NONCE_TTL_SECONDS));
            if (Boolean.TRUE.equals(first)) {
                return false;
            }
            log.warn("nonce 重复使用, 拒绝（疑似重放）, nonce: {}", nonce);
            return true;
        } catch (Exception e) {
            // Redis 异常：fail-open + 告警（与 SessionRegistry 等组件的 best-effort 策略一致）
            log.error("nonce 一次性缓存 Redis 异常, fail-open, e: {}", e.getMessage());
            return false;
        }
    }
}
