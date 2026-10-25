package org.playmore.api.util;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import io.vertx.core.eventbus.ReplyException;
import com.google.protobuf.InvalidProtocolBufferException;
import org.playmore.api.exception.GameError;
import org.playmore.api.exception.GameException;

/**
 * Handler 异常处理工具
 * <p>
 * 统一将异常转换为 {@link GameError} 错误码（int），
 * 不再依赖 {@code BasePb.Base} 作为中间层。
 *
 * @author Administrator
 */
public class HandlerUtil {

    private static final Logger log = LogManager.getLogger(HandlerUtil.class);


    /**
     * 处理异常情况并返回对应的错误码
     *
     * @param t 异常对象
     * @return 错误码（{@link GameError} 枚举的 code 值）
     */
    public static int resolveErrorCode(Throwable t) {
        Throwable throwable;
        Throwable ex = (throwable = t.getCause()) == null ? t : throwable;

        if (ex instanceof GameException ge) {
            // 游戏异常：使用携带的错误码
            if (ge.isSystemError()) {
                log.error("{}{}", ex.toString(), ex);
            } else {
                log.warn("{}{}", ex.toString(), ex);
            }
            return ge.getCode();
        } else if (ex instanceof InvalidProtocolBufferException) {
            // 请求 PB 解码失败（坏包）：框架层 bindRequest 抛出，折算成协议错误码回包。
            // 恶意客户端可能刷坏包，网关侧已有限流兜底，这里只 warn 不 error
            log.warn("协议解码失败: {}", ex.getMessage());
            return GameError.PARSE_PROTO_FAIL.getCode();
        } else if (ex instanceof ReplyException replyEx) {
            // 集群 EventBus 通信异常
            log.error("EventBus通信异常: {}", replyEx.getMessage(), replyEx);
            GameError error = switch (replyEx.failureType()) {
                case TIMEOUT -> GameError.EVENTBUS_TIMEOUT;
                case NO_HANDLERS -> GameError.EVENTBUS_NO_HANDLERS;
                default -> GameError.EVENTBUS_SEND_FAIL;
            };
            return error.getCode();
        } else {
            // 未处理的其他类型异常
            log.error("未处理异常: {}", ex.getMessage(), ex);
            return GameError.UNKNOWN_ERROR.getCode();
        }
    }
}
