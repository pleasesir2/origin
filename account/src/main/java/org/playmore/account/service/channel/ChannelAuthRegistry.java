package org.playmore.account.service.channel;

import java.util.Map;

/**
 * 渠道认证器注册表（登录入口鉴权的唯一查询点）。
 * <p>
 * 静态注册、运行期只读：新增第三方渠道时在此登记实现类。
 * <b>未注册的渠道一律拒绝</b>——正式接入渠道前，除 internal（默认关闭）外
 * 不存在任何可登录渠道，防止任意来源伪造 openId 绕过鉴权。
 *
 * @author playmore
 */
public final class ChannelAuthRegistry {

    /** 渠道标识 → 认证器（启动期构建，运行期只读，无锁读安全） */
    private static final Map<String, ChannelAuthenticator> AUTHENTICATORS = Map.of(
            InternalChannelAuthenticator.CHANNEL, new InternalChannelAuthenticator()
    );

    private ChannelAuthRegistry() {
    }

    /**
     * 按渠道标识查找认证器。
     *
     * @return 对应认证器；渠道未注册返回 null（调用方必须拒绝登录）
     */
    public static ChannelAuthenticator find(String channel) {
        if (channel == null || channel.isEmpty()) {
            return null;
        }
        return AUTHENTICATORS.get(channel);
    }
}
