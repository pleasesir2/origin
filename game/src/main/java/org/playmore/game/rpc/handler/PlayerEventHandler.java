package org.playmore.game.rpc.handler;

import com.google.protobuf.Message;

/**
 * 玩家事件处理接口
 *
 * @param <Rq>    请求 Protobuf 类型（框架层按 cmdId 绑定解析后注入）
 * @param <Result> 响应 Protobuf 类型
 * @author Administrator
 */
public interface PlayerEventHandler<Rq extends Message, Result extends Message> {

    Result playerEvent(Rq rq) throws Exception;
}
