package org.playmore.api.actor;

import io.vertx.core.Future;
import io.vertx.core.MultiMap;

/**
 * Actor 激活 SPI（必达投递的框架层扩展点，按 Actor 域注册）。
 * <p>
 * <b>定位</b>：泛化原 {@code PlayerActivator}（只认 long roleId 的单例 Holder），
 * 让 chat 的 ChatPlayerActor、公会、房间等未来 Actor 家族复用同一套必达激活机制。
 * <p>
 * 解耦"发送框架（{@code api} 模块的 {@code VertxUtil}）"与"Actor 加载/部署实现
 * （{@code game} / {@code chat} 等服务的 ActivationService）"之间的模块依赖：
 * 各服务启动期按<b>域入口地址</b>（{@code EventBusEntry.PLAYER_INTERNAL_EVENT} 等）
 * 注册实现到 {@link ActorActivatorRegistry}，EventBus 出站拦截器按消息头声明的域查找调用。
 * <p>
 * <b>hints 为什么用 {@link MultiMap}</b>：player 域自己从 hints 里取
 * {@code channelId} / {@code gatewayServerId}，chat 域可以塞自己的上下文，
 * api 层不为某个域的参数长字段。
 *
 * @author playmore
 */
@FunctionalInterface
public interface ActorActivator {

    /**
     * 确保目标 Actor 驻留（含按需加载部署 + 并发去重）。
     *
     * @param targetId 目标实例 id（域内唯一标识的字符串形式，player 域为 roleId 数字串）
     * @param hints    激活上下文（消息头透传，如 channelId / gatewayServerId）
     * @return true=已就绪可投递；false=目标不存在（存档缺失）
     */
    Future<Boolean> ensureActive(String targetId, MultiMap hints);
}
