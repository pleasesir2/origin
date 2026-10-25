package org.playmore.api.redis;

import io.vertx.core.Future;
import io.vertx.redis.client.Redis;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.RedisOptions;
import io.vertx.redis.client.ProtocolVersion;
import io.vertx.redis.client.Request;
import io.vertx.redis.client.Response;
import lombok.Getter;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.VertxHolder;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Redis 公共缓存统一连接管理器（对标 {@link org.playmore.common.config.AppConfig} 体系下的 MongoManager）。
 * <p>
 * 作为全服务共享的公共缓存基础设施，用于：
 * <ul>
 *   <li>账号服：存储 {@code token → accountId} 映射（TTL），账号唯一性索引</li>
 *   <li>网关：连接确认阶段校验 token 有效性并取得 accountId</li>
 *   <li>游戏服：begingame 阶段二次校验 token</li>
 * </ul>
 * <p>
 * 配置示例（application.conf）：
 * <pre>
 * redis {
 *   enabled = true
 *   connection_string = "redis://127.0.0.1:6379"
 *   max_pool_size = 16
 * }
 * </pre>
 * <p>
 * <b>线程安全</b>：Vert.x {@link Redis} / {@link RedisAPI} 客户端线程安全，可被多线程共享。
 *
 * @author playmore
 */
@Log4j2
public class RedisManagerComponent implements ComponentLifecycle {

    /**
     * Redis 客户端（底层连接池由 Vert.x 管理）
     */
    private Redis redis;

    /**
     * 命令式 API 封装
     */
    @Getter
    private RedisAPI api;

    /**
     * 是否已启用（未配置 redis 或 enabled=false 时为 false，所有操作快速失败）
     */
    @Getter
    private volatile boolean enabled;

    @Override
    public String name() {
        return "redis-manager";
    }

    /**
     * 组件启动：初始化 Redis 连接管理器
     */
    @Override
    public void start() {
        boolean cfgEnabled = AppConfig.getBoolean("redis.enabled", true);
        if (!cfgEnabled) {
            log.warn("Redis 公共缓存未启用（redis.enabled=false）");
            this.enabled = false;
            return;
        }
        String connStr = AppConfig.getString("redis.connection_string", "redis://127.0.0.1:6379");
        int maxPoolSize = AppConfig.getInt("redis.max_pool_size", 16);

        RedisOptions options = new RedisOptions()
                .setConnectionString(connStr)
                .setMaxPoolSize(maxPoolSize)
                // 强制 RESP2：vertx-redis-client 4.5 默认协议协商（HELLO）在与 Redis ≥ 6 建连时
                // 会升级到 RESP3，Stream 类命令（XREADGROUP / XREVRANGE / XAUTOCLAIM）在 RESP3
                // 下返回 Map 形态（{streamKey: {entryId: [field, val...]}}），而全项目响应解析
                // 按 RESP2 扁平数组下标约定（如 ChatArchiveActor.isEmptyResponse 的 first.get(1)），
                // RESP3 直接抛 "Multi is a Map"。统一锁 RESP2，与所有既有解析契约对齐；
                // 未来若迁 RESP3，需先把 Stream 解析点改成 shape 无关（getKeys / get(String)）。
                .setPreferredProtocolVersion(ProtocolVersion.RESP2);
        this.redis = Redis.createClient(VertxHolder.vertx, options);
        this.api = RedisAPI.api(redis);
        this.enabled = true;
        log.info("[start] Redis 公共缓存初始化完成, connection: {}, maxPoolSize: {}", connStr, maxPoolSize);
    }

    // ======================== 常用便捷方法 ========================

    /**
     * Pipeline 批量执行（一次 RTT 完成多条命令；重连风暴等 N+1 读场景的往返收敛）。
     * <p>
     * 从连接池借出连接执行 {@code RedisConnection.batch} 后立即归还；
     * 单条命令失败不影响其余命令的返回（响应按提交顺序对应）。
     */
    public Future<List<Response>> batch(List<Request> commands) {
        ensureEnabled();
        if (commands.isEmpty()) {
            return Future.succeededFuture(List.of());
        }
        return redis.connect()
                .compose(conn -> conn.batch(commands)
                        .onComplete(ar -> conn.close()));
    }

    /**
     * 写入键值并设置过期时间（秒）
     *
     * @param key     键
     * @param seconds TTL（秒）
     * @param value   值
     */
    public Future<Response> setex(String key, long seconds, String value) {
        ensureEnabled();
        return api.setex(key, String.valueOf(seconds), value);
    }

    /**
     * 读取字符串值
     *
     * @param key 键
     * @return 值（不存在返回 null）
     */
    public Future<String> get(String key) {
        ensureEnabled();
        return api.get(key).map(r -> r == null ? null : r.toString());
    }

    /**
     * SET key value PX ttl（普通短 TTL 标记；doc/50 §10.5 空频道负缓存标记等场景）。
     */
    public Future<Boolean> setPx(String key, String value, long ttlMs) {
        ensureEnabled();
        return api.set(List.of(key, value, "PX", String.valueOf(ttlMs)))
                .map(Objects::nonNull);
    }

    /**
     * 读取字符串值并把 TTL 收缩到指定窗口（单次往返的原子 Lua 脚本）。
     * <p>
     * 等价于「{@code GET} 校验 → {@code SET ... EX} 同值覆写收缩 TTL」两步操作的合并：
     * <ul>
     *   <li>键不存在：脚本提前返回 nil，不做任何写入；</li>
     *   <li>键存在：以<b>读到的原值</b>覆写并收缩 TTL，返回值——不存在读旧写新的竞态窗口；</li>
     *   <li>单 key 脚本在 Redis 端原子执行，校验与收缩之间不会被其他命令插入。</li>
     * </ul>
     *
     * @param key        键
     * @param ttlSeconds 收缩后的 TTL（秒），必须 &gt; 0
     * @return 原值（键不存在返回 null）
     */
    public Future<String> getAndShrinkTtl(String key, long ttlSeconds) {
        ensureEnabled();
        // eval [script, numkeys, key..., argv...]：GET 不到直接返回 nil，GET 到则以原值收缩 TTL
        return api.eval(List.of(GET_AND_SHRINK_TTL_SCRIPT, "1", key, String.valueOf(ttlSeconds)))
                .map(r -> r == null ? null : r.toString());
    }

    /** GET + 同值收缩 TTL 的原子脚本（见 {@link #getAndShrinkTtl}） */
    private static final String GET_AND_SHRINK_TTL_SCRIPT =
            "local v = redis.call('GET', KEYS[1]) "
            + "if v then redis.call('SET', KEYS[1], v, 'EX', ARGV[1]) end "
            + "return v";

    /**
     * 删除键
     *
     * @param key 键
     */
    public Future<Response> del(String key) {
        ensureEnabled();
        return api.del(List.of(key));
    }

    /**
     * 原子自增（键不存在时从 0 开始）
     *
     * @param key 键
     * @return 自增后的值
     */
    public Future<Long> incr(String key) {
        ensureEnabled();
        return api.incr(key).map(Response::toLong);
    }

    /**
     * 仅当键不存在时写入（分布式锁 / 唯一性占位），并设置 TTL（秒）
     *
     * @param key     键
     * @param value   值
     * @param seconds TTL（秒）
     * @return true=写入成功（键此前不存在）
     */
    public Future<Boolean> setNxEx(String key, String value, long seconds) {
        ensureEnabled();
        // SET key value NX EX seconds
        return api.set(List.of(key, value, "NX", "EX", String.valueOf(seconds)))
                .map(Objects::nonNull);
    }

    /**
     * 仅当键不存在时写入（分布式锁 / 唯一性占位），并设置 TTL（毫秒）—— doc/refactor/49 D7：
     * 频道 mid 重建单飞锁需要毫秒级 TTL（10s 默认）。
     *
     * @param key     键
     * @param value   值
     * @param ttlMs   TTL（毫秒）
     * @return true=写入成功（键此前不存在）
     */
    public Future<Boolean> setNxPx(String key, String value, long ttlMs) {
        ensureEnabled();
        // SET key value NX PX ttlMs
        return api.set(List.of(key, value, "NX", "PX", String.valueOf(ttlMs)))
                .map(Objects::nonNull);
    }

    private void ensureEnabled() {
        if (!enabled) {
            throw new IllegalStateException("Redis 公共缓存未启用，请检查 redis 配置");
        }
    }

    // ======================== Hash / Set / ZSet 便捷方法（chat 无状态化，doc/refactor/44 §8） ========================

    /**
     * 读取整个 Hash（字段 → 值）。
     *
     * @param key Hash key
     * @return 字段值映射（不存在返回空 Map）
     */
    public Future<Map<String, String>> hGetAll(String key) {
        ensureEnabled();
        return api.hgetall(key).map(r -> {
            Map<String, String> out = new java.util.HashMap<>();
            if (r != null) {
                for (String field : r.getKeys()) {
                    Response v = r.get(field);
                    out.put(field, v == null ? null : v.toString());
                }
            }
            return out;
        });
    }

    /**
     * 批量读取 Hash 部分字段（会话列表 meta 批量拉取，§7.2 pipeline 化）。
     *
     * @param key    Hash key
     * @param fields 字段列表
     * @return 字段 → 值（不存在的字段值为 null）
     */
    public Future<Map<String, String>> hMGet(String key, List<String> fields) {
        ensureEnabled();
        List<String> args = new java.util.ArrayList<>(1 + fields.size());
        args.add(key);
        args.addAll(fields);
        return api.hmget(args).map(r -> {
            Map<String, String> out = new java.util.HashMap<>();
            if (r != null) {
                for (int i = 0; i < r.size() && i < fields.size(); i++) {
                    Response v = r.get(i);
                    out.put(fields.get(i), v == null ? null : v.toString());
                }
            }
            return out;
        });
    }

    /**
     * 写 Hash 多字段（已读位点覆盖写，P7）。
     *
     * @param key      Hash key
     * @param fieldValues 交替 field / value 对
     */
    public Future<Response> hSet(String key, Map<String, String> fieldValues) {
        ensureEnabled();
        List<String> args = new java.util.ArrayList<>(1 + fieldValues.size() * 2);
        args.add(key);
        fieldValues.forEach((f, v) -> {
            args.add(f);
            args.add(v);
        });
        return api.hset(args);
    }

    /**
     * Hash 单字段读。
     */
    public Future<String> hGet(String key, String field) {
        ensureEnabled();
        return api.hget(key, field).map(r -> r == null ? null : r.toString());
    }

    /**
     * Hash 字段自增（定序水位 HINCRBY，§7.1-④）。
     *
     * @return 自增后的值
     */
    public Future<Long> hIncrBy(String key, String field, long delta) {
        ensureEnabled();
        return api.hincrby(key, field, String.valueOf(delta)).map(Response::toLong);
    }

    /**
     * 成员是否存在（私聊黑名单 SISMEMBER，§4.3-Q5）。
     */
    public Future<Boolean> sIsMember(String key, String member) {
        ensureEnabled();
        return api.sismember(key, member).map(r -> r != null && r.toLong() == 1L);
    }

    /**
     * ZSet 追加 / 更新成员分数（私聊会话列表 ZADD，P8）。
     */
    public Future<Response> zAdd(String key, double score, String member) {
        ensureEnabled();
        return api.zadd(List.of(key, String.valueOf(score), member));
    }

    /**
     * ZSet 按分数倒序取成员 + 分数（会话列表读路径 §7.2）。
     *
     * @return 交替 (member, score) 的列表
     */
    public Future<List<ZEntry>> zRevRangeWithScores(String key, int offset, int count) {
        ensureEnabled();
        return api.zrevrange(List.of(key, String.valueOf(offset), String.valueOf(offset + count - 1), "WITHSCORES"))
                .map(r -> {
                    List<ZEntry> out = new java.util.ArrayList<>();
                    if (r != null) {
                        for (int i = 0; i + 1 < r.size(); i += 2) {
                            out.add(new ZEntry(r.get(i).toString(), r.get(i + 1).toDouble()));
                        }
                    }
                    return out;
                });
    }

    /** ZSet 条目（member + score） */
    public record ZEntry(String member, double score) {
    }

    /**
     * 设置 key 过期（毫秒）。
     */
    public Future<Response> pexpire(String key, long millis) {
        ensureEnabled();
        return api.pexpire(List.of(key, String.valueOf(millis)));
    }

    /**
     * 组件停止：关闭 Redis 连接
     */
    @Override
    public void stop() {
        if (redis != null) {
            try {
                redis.close();
                log.info("[stop] Redis 公共缓存已关闭");
            } catch (Exception e) {
                log.error("关闭 Redis 公共缓存失败", e);
            }
        }
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }

    /**
     * 关闭 Redis 连接（兼容旧代码，推荐使用 stop()）
     *
     * @deprecated 使用 {@link #stop()} 代替，由 ComponentLifecycle 统一管理
     */
    @Deprecated
    public void shutdown() {
        stop();
    }
}
