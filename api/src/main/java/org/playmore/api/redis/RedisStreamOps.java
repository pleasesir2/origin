package org.playmore.api.redis;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.redis.client.Response;

import java.util.ArrayList;
import java.util.List;

/**
 * Redis Stream 操作封装（doc/refactor/44 §7 —— chat 热态消息 + 归档队列的载体）。
 * <p>
 * 覆盖聊天无状态化所需的全部 Stream 命令：
 * <ul>
 *   <li>热态读写：{@code XADD MAXLEN ~}（近似裁剪 O(1)）/ {@code XREVRANGE}（倒序拉取）</li>
 *   <li>归档消费者组：{@code XGROUP CREATE} / {@code XREADGROUP} / {@code XACK} / {@code XAUTOCLAIM}</li>
 *   <li>观测：{@code XLEN}（归档积压 lag，§10.6.6）</li>
 * </ul>
 * 所有方法为薄封装（参数顺序与 Redis 命令一致），返回 Vert.x 原生 {@link Response}
 * 由调用方按需解析。
 *
 * @author playmore
 */
@Singleton
public class RedisStreamOps {

    private final RedisManagerComponent redis;

    @Inject
    public RedisStreamOps(RedisManagerComponent redis) {
        this.redis = redis;
    }

    // ======================== 热态读写 ========================

    /**
     * 追加 Stream entry（近似裁剪，O(1)，§7.1-⑥）。
     *
     * @param key              Stream key
     * @param approximateMaxLen 近似上限（{@code MAXLEN ~N}；&lt;= 0 表示不裁剪）
     * @param fieldValues      交替 field / value 对（必须成对，数量为偶数）
     * @return entry id
     */
    public Future<Response> xadd(String key, long approximateMaxLen, List<String> fieldValues) {
        List<String> args = new ArrayList<>(4 + fieldValues.size());
        args.add(key);
        if (approximateMaxLen > 0) {
            args.add("MAXLEN");
            args.add("~");
            args.add(String.valueOf(approximateMaxLen));
        }
        args.add("*");
        args.addAll(fieldValues);
        return redis.getApi().xadd(args);
    }

    /**
     * 倒序拉取最近 entries（chat_history 热态读路径，§7.2-③）。
     *
     * @param key   Stream key
     * @param count 最大条数
     * @return 按时间倒序的 entries
     */
    public Future<Response> xrevrange(String key, int count) {
        return redis.getApi().xrevrange(List.of(key, "+", "-", "COUNT", String.valueOf(count)));
    }

    /** Stream 长度（归档积压观测，§10.6.6）。 */
    public Future<Response> xlen(String key) {
        return redis.getApi().xlen(key);
    }

    /**
     * 删除 entry（撤回 F15：XDEL + 广播撤回帧）。
     */
    public Future<Response> xdel(String key, String... entryIds) {
        List<String> args = new ArrayList<>(1 + entryIds.length);
        args.add(key);
        args.addAll(List.of(entryIds));
        return redis.getApi().xdel(args);
    }

    // ======================== 归档消费者组（§7.4） ========================

    /**
     * 创建消费者组（幂等：BUSYGROUP 视为成功）。
     *
     * @param key   Stream key（归档队列 chat:arch）
     * @param group 消费者组名
     */
    public Future<Void> xgroupCreate(String key, String group) {
        // MKSTREAM：队列不存在时自动创建（首个实例启动）
        return redis.getApi().xgroup(List.of("CREATE", key, group, "$", "MKSTREAM"))
                .<Void>mapEmpty()
                .recover(t -> {
                    String msg = t.getMessage();
                    if (msg != null && msg.contains("BUSYGROUP")) {
                        return Future.succeededFuture();
                    }
                    return Future.failedFuture(t);
                });
    }

    /**
     * 消费者组读取（归档主循环）。
     *
     * @param key      Stream key
     * @param group    消费者组
     * @param consumer 消费者名（chat 实例节点标识）
     * @param count    最多读取条数
     * @return 新消息（不含 pending）
     */
    public Future<Response> xreadgroup(String key, String group, String consumer, int count) {
        return redis.getApi().xreadgroup(List.of(
                "GROUP", group, consumer,
                "COUNT", String.valueOf(count),
                "STREAMS", key, ">"));
    }

    /**
     * 确认处理完成（至少一次 → 归档落 Mongo 后 ACK）。
     */
    public Future<Response> xack(String key, String group, List<String> entryIds) {
        List<String> args = new ArrayList<>(2 + entryIds.size());
        args.add(key);
        args.add(group);
        args.addAll(entryIds);
        return redis.getApi().xack(args);
    }

    /**
     * 接管超时 pending（实例崩溃后消息被本组其他消费者接管，§7.4-C2/C4）。
     *
     * @param key       Stream key
     * @param group     消费者组
     * @param consumer  接管者
     * @param minIdleMs 最小空闲毫秒
     * @param count     最多接管条数
     * @return (next-cursor, entries...) 响应
     */
    public Future<Response> xautoclaim(String key, String group, String consumer,
                                       long minIdleMs, int count) {
        // vertx-redis-client 的 xautoclaim 签名随版本波动，用 send 直发保稳
        return redis.getApi().send(io.vertx.redis.client.Command.XAUTOCLAIM,
                key, group, consumer,
                String.valueOf(minIdleMs), "0", "COUNT", String.valueOf(count));
    }
}
