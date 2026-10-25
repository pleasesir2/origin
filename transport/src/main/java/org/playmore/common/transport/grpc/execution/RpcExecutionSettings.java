package org.playmore.common.transport.grpc.execution;

import com.typesafe.config.Config;
import org.playmore.common.config.AppConfig;

import java.util.concurrent.TimeUnit;

/**
 * 虚拟线程执行域容量配置（doc/refactor/47）
 * <p>
 * 这些是<b>服务端容量参数</b>，只从人工 {@code transport.conf} /
 * {@code application.conf} 读取，<b>不写入</b> {@code transport-generated.conf}：
 * 所有项都有默认值，普通开发者不需要增加配置；只有容量规划时才覆盖。
 * <pre>
 * transport.grpc.virtual-execution {
 *   max-active = 4096
 *   max-queued = 8192
 *   max-queue-wait = 100ms
 *   shutdown-grace = 10s
 * }
 * </pre>
 *
 * @author zhangpeng
 */
public record RpcExecutionSettings(
        /** 已进入虚拟线程（含正在执行与 await I/O 挂起）的最大请求数 */
        int maxActive,
        /** 等待 active permit 的显式有界队列长度上限 */
        int maxQueued,
        /** 排队等待上限（超过则在开始执行前拒绝） */
        long maxQueueWaitMs,
        /** 停机等待 active/queued 归零的宽限上限 */
        long shutdownGraceMs) {

    private static final String BASE = "transport.grpc.virtual-execution";

    /**
     * 从全局配置加载（无配置时全部取默认值）。
     * <p>
     * base 路径 {@code transport.grpc.virtual-execution}（chat 域等通用场景）。
     */
    public static RpcExecutionSettings load() {
        return load(BASE);
    }

    /**
     * 从全局配置的指定 base 路径加载（业务域独立容量规划用，doc/refactor/48 §10.5）。
     * <p>
     * 示例：game 的 ops 控制面执行域
     * {@code load("transport.grpc.virtual-execution.game-ops")} 对应配置：
     * <pre>
     * transport.grpc.virtual-execution.game-ops {
     *   max-active = 8
     *   max-queued = 64
     *   max-queue-wait = 50ms
     *   shutdown-grace = 5s
     * }
     * </pre>
     * 数值必须按下游容量（Redis / Mongo 连接池）与压测结果配置，不能照抄默认值。
     *
     * @param basePath 配置 base 路径（如 {@code transport.grpc.virtual-execution.game-ops}）
     */
    public static RpcExecutionSettings load(String basePath) {
        Config c = AppConfig.getConfig();
        return new RpcExecutionSettings(
                intOf(c, basePath + ".max-active", 4096),
                intOf(c, basePath + ".max-queued", 8192),
                durationOf(c, basePath + ".max-queue-wait", 100),
                durationOf(c, basePath + ".shutdown-grace", 10_000));
    }

    private static int intOf(Config c, String path, int defaultValue) {
        return c != null && c.hasPath(path) ? c.getInt(path) : defaultValue;
    }

    /** typesafe Config 原生 duration 解析（支持 "100ms" / "10s" 写法），缺省按毫秒数兜底 */
    private static long durationOf(Config c, String path, long defaultMs) {
        if (c == null || !c.hasPath(path)) {
            return defaultMs;
        }
        try {
            return c.getDuration(path, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            return c.getLong(path);
        }
    }
}
