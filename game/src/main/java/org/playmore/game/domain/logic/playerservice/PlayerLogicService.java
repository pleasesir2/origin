package org.playmore.game.domain.logic.playerservice;

import com.google.inject.Singleton;
import org.playmore.common.internal.proto.PbActivateContext;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.annotation.ExternalSubscribe;
import org.playmore.api.annotation.Subscribe;
import org.playmore.api.rpc.RpcCmdEnvelope;
import org.playmore.api.rpc.RpcCmdExecutor;
import org.playmore.api.util.VertxUtil;
import org.playmore.api.verticle.eventbus.event.impl.PlayerEvent;
import org.playmore.api.verticle.eventbus.event.impl.ShareEvent;
import org.playmore.common.transport.proto.RpcResponse;

/**
 * PlayerActor 域事件订阅外置服务（缩减 PlayerActor 体量）。
 * <p>
 * 与玩家实例弱耦合的 {@code @Subscribe} 订阅方法集中于此，经
 * {@code @ExternalSubscribe(verticle = PlayerActor.class)} 绑定：编译期由
 * SubscribeCodegenProcessor 合并进 {@code PlayerActor$$SubscribeDispatcher}，
 * 与 Actor 自身的 {@code @Subscribe} 路由统一分发（在 PlayerActor 的消息上下文中
 * 串行执行，线程语义不变；消息返回时由 BaseVerticle 清掉任务 lineage）。需要玩家实例时经
 * {@link VertxUtil#actor()} 获取当前消息上下文中的 PlayerActor。
 * <p>
 * 仍保留在 {@link PlayerSessionService}。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class PlayerLogicService {

    /**
     * 服务器启动后处理逻辑
     *
     * @param empty 空置方法参数
     */
    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(shareEvent = ShareEvent.SERVER_START))
    public void serverStartLogic(String empty) {
    }

    /**
     * 接收玩家命令信封（客户端业务入口，经归并入口分发）。
     * <p>
     * 载荷为不可变 {@link RpcCmdEnvelope}（D2：跨线程只传不可变数据），
     * handler 构造 + 执行由 {@link RpcCmdExecutor} 在本 Actor 的虚拟线程上完成；
     * {@code setPlayerActor(this)} 由 executor 通过 {@code VertxUtil.actor()} 注入。
     * 异常监控由 BaseVerticle 归并 consumer 统一处理（日志、慢请求指标、traceId），
     * OTel 链路追踪由 BaseRpcHandler.run() 模板方法处理。
     *
     * @param envelope 玩家命令信封
     * @return handler 是 BaseReturnHandler 时为 RpcResponse（request/reply 契约），否则 null
     */
    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(playerEvent = PlayerEvent.EXC_PLAYER_EVENT))
    public RpcResponse playerEvent(RpcCmdEnvelope envelope) {
        return RpcCmdExecutor.execute(envelope);
    }

    /**
     * 补齐激活上下文。仅「已在内存但未在线」经 EventBus 进入；
     * 冷部署 / 创角在 deployVerticle 前直写，不走本事件。
     */
    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(playerEvent = PlayerEvent.APPLY_ACTIVATE_CONTEXT))
    public Boolean applyActivateContext(PbActivateContext ctx) {
        return VertxUtil.<PlayerActor>actor().applyActivateContext(ctx);
    }

    /**
     * 跨天消息处理
     *
     * @param syncClient 是否同步客户端
     */
    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(playerEvent = PlayerEvent.ROLE_ACROSS_DAY))
    public void dealAcrossDay(boolean syncClient) {
        PlayerActor player = VertxUtil.actor();
        log.info("roleId: {}, 跨天处理开始...", player.getRoleId());
        log.info("roleId: {}, 跨天处理结束", player.getRoleId());
    }

    /**
     * 配置重载
     *
     * @param empty 传入参数
     */
    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(playerEvent = PlayerEvent.ROLE_CONFIG_RELOAD))
    public void configReload(String empty) {
    }

    /**
     * 停服 ACK 存档（request-reply 模式）
     * <p>
     * 由 PlayerManager.saveAllPlayersWithAck() 在停服时逐个 request 给每个 PlayerActor，
     * 执行 saveNow() 后 reply 存档结果。
     *
     * @param empty 空参数
     * @return 存档是否成功
     */
    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(playerEvent = PlayerEvent.SAVE_AND_ACK))
    public Boolean saveAndAck(String empty) {
        PlayerActor player = VertxUtil.actor();
        log.info("停服 ACK 存档, roleId: {}", player.getRoleId());
        try {
            return player.saveNow();
        } catch (Exception e) {
            log.error("停服 ACK 存档异常, roleId: {}, error: {}", player.getRoleId(), e);
            return false;
        }
    }

    /**
     * 停服前全量存档（广播事件）
     * <p>
     * 由 GracefulShutdown 在 Phase 2.5 阶段广播触发，
     * 所有 PlayerActor 收到后执行 saveNow() 即时存盘，
     * 确保停服前所有脏数据都写入 DB。
     *
     * @param empty 空参数
     */
    @ExternalSubscribe(verticle = PlayerActor.class, subscribe = @Subscribe(shareEvent = ShareEvent.SAVE_ALL_BEFORE_SHUTDOWN))
    public void saveAllBeforeShutdown(String empty) {
        PlayerActor player = VertxUtil.actor();
        log.info("停服存档, roleId: {}", player.getRoleId());
        if (!player.saveNow()) {
            log.error("停服广播存档未落盘, roleId: {}", player.getRoleId());
        }
    }
}
