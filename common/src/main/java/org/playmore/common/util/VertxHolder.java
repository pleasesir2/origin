package org.playmore.common.util;

import io.vertx.core.Vertx;

/**
 * Vert.x 实例持有者
 * <p>
 * 使用本地模式（非集群），跨服通讯通过 gRPC + etcd 实现。
 */
public class VertxHolder {

    public static Vertx vertx;

    /**
     * 本地模式初始化
     */
    public static void init(Vertx vertx) {
        VertxHolder.vertx = vertx;
    }
}
