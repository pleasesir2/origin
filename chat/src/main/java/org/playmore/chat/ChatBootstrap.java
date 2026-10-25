package org.playmore.chat;

import lombok.extern.log4j.Log4j2;
import org.playmore.chat.module.ChatModule;
import org.playmore.api.server.ServerBootstrap;

/**
 * chat server 启动入口
 * <p>
 * 完全使用公共 {@link ServerBootstrap} 模板：只提供 Module。
 * 所有组件（gRPC 传输层、Groovy 引擎、HTTP 服务等）由 {@code components.conf} 驱动。
 *
 * @author zhangpeng
 */
@Log4j2
public class ChatBootstrap {

    static void main(String[] args) {
        new ServerBootstrap("ChatServer", new ChatModule())
                .shutdownTimeoutSeconds(15)
                .start();
    }
}
