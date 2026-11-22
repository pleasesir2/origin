package org.playmore.common.wal;

/**
 * 停服 WAL 的超时层次。外层必须能包住内层，避免「排空已经放弃，写线程却先被 halt」
 * 或「同步 checkpoint 在未确认批次还在时把记录标成已安全」。
 * <p>
 * 由小到大：checkpoint 等待 &lt; 写入域关闭 &lt; 地图 Actor 排空 &lt; 世界组件等待卸 Actor。
 * 排空在前，写入域关闭在后；关闭预算仍大于一次 checkpoint，用来排空停服末尾提交的任务。
 * 世界组件必须等 Actor 排空结束，再进入 WAL 的同步 checkpoint。
 */
public final class WalDurabilityBudget {

    /** 停服 checkpoint 在写线程上的等待上限。 */
    public static final long CHECKPOINT_AWAIT_MS = 8_000L;

    /** 写入域关闭时排空环内任务的上限，必须盖住一次 checkpoint。 */
    public static final long DOMAIN_SHUTDOWN_MS = 12_000L;

    /**
     * 地图 Actor 停服排空上限，必须盖住 Mongo 确认和写线程上的 checkpoint。
     */
    public static final long ACTOR_DRAIN_MS = 30_000L;

    /**
     * 世界组件等待 Verticle undeploy 的上限。停服顺序是先卸地图 Actor，再对 WAL 做同步 checkpoint。
     * 这一层必须盖住 Actor 排空，否则 checkpoint 会在未确认批次还在写的时候就开始关文件。
     */
    public static final long COMPONENT_STOP_MS = 35_000L;

    /** 停服全员存档等待。默认与 {@code player.shutdown.save-timeout-seconds} 一致。 */
    public static final long PLAYER_SAVE_ALL_MS = 10_000L;

    /** Vert.x 关闭等待。与 {@code GracefulShutdown} 的 shutdownTimeoutSeconds 一致。 */
    public static final long VERTX_CLOSE_MS = 15_000L;

    /** 部署侧强杀时间。停服链必须落在这之内。 */
    public static final long SHUTDOWN_TOTAL_MS = 90_000L;

    static {
        long[] chain = {CHECKPOINT_AWAIT_MS, DOMAIN_SHUTDOWN_MS, ACTOR_DRAIN_MS, COMPONENT_STOP_MS};
        for (int i = 1; i < chain.length; i++) {
            if (chain[i - 1] >= chain[i]) {
                throw new ExceptionInInitializerError("WAL 超时层次被破坏: " + java.util.Arrays.toString(chain));
            }
        }
        if (PLAYER_SAVE_ALL_MS + COMPONENT_STOP_MS + VERTX_CLOSE_MS >= SHUTDOWN_TOTAL_MS) {
            throw new ExceptionInInitializerError("停服总预算超过强杀时间");
        }
    }

    private WalDurabilityBudget() {
    }
}
