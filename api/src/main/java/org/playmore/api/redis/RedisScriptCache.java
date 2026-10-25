package org.playmore.api.redis;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.redis.client.RedisAPI;
import io.vertx.redis.client.Response;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Redis Lua 脚本缓存（doc/refactor/44 §7.1 —— chat 无状态化的原子仲裁层）。
 * <p>
 * 职责：{@code SCRIPT LOAD} 预热 → {@code EVALSHA} 执行 → {@code NOSCRIPT} 自动回退
 * （重新 LOAD 后重试一次）。聊天定序 Lua（chat_publish / chat_lease）把 7~8 个逻辑操作
 * 压成 1 次 RTT（§10.3 手法 1），本组件是其执行引擎。
 * <p>
 * <b>线程安全</b>：sha 缓存为 ConcurrentHashMap；RedisAPI 线程安全。
 *
 * @author playmore
 */
@Singleton
public class RedisScriptCache {

    /** script 文本 → sha1（SCRIPT LOAD 结果） */
    private final Map<String, String> shaCache = new ConcurrentHashMap<>();

    private final RedisManagerComponent redis;

    @Inject
    public RedisScriptCache(RedisManagerComponent redis) {
        this.redis = redis;
    }

    /**
     * 执行 Lua 脚本（EVALSHA + NOSCRIPT 自动回退）。
     *
     * @param script Lua 脚本文本（首见时自动 SCRIPT LOAD）
     * @param keys   KEYS 列表
     * @param args   ARGV 列表
     * @return 脚本返回值
     */
    public Future<Response> eval(String script, List<String> keys, List<String> args) {
        RedisAPI api = redis.getApi();
        String sha = shaCache.get(script);
        if (sha != null) {
            return evalshaWithFallback(api, script, sha, keys, args, false);
        }
        // 首见：SCRIPT LOAD 后 EVALSHA
        return api.script(List.of("LOAD", script)).compose(loaded -> {
            String s = loaded.toString();
            shaCache.put(script, s);
            return evalshaWithFallback(api, script, s, keys, args, false);
        });
    }

    private Future<Response> evalshaWithFallback(RedisAPI api, String script, String sha,
                                                 List<String> keys, List<String> args,
                                                 boolean retried) {
        List<String> params = new ArrayList<>(2 + keys.size() + args.size());
        params.add(sha);
        params.add(String.valueOf(keys.size()));
        params.addAll(keys);
        params.addAll(args);
        return api.evalsha(params).recover(t -> {
            // NOSCRIPT：脚本被 Redis FLUSHALL / 重启清掉 → 重新 LOAD 再试一次
            if (!retried && isNoScript(t)) {
                shaCache.remove(script);
                return api.script(List.of("LOAD", script)).compose(loaded -> {
                    shaCache.put(script, loaded.toString());
                    return evalshaWithFallback(api, script, loaded.toString(), keys, args, true);
                });
            }
            return Future.failedFuture(t);
        });
    }

    private static boolean isNoScript(Throwable t) {
        String msg = t.getMessage();
        return msg != null && msg.contains("NOSCRIPT");
    }
}
