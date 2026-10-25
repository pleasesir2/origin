package org.playmore.game.server.login;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import lombok.extern.log4j.Log4j2;
import org.playmore.api.cache.AsyncLoadCache;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.api.exception.GameError;
import org.playmore.api.exception.GameException;
import org.playmore.game.domain.db.dao.ServerConfig;

import java.time.Duration;

/**
 * 登录「查/建角色」异步缓存（doc/refactor/43 §7）。
 * <p>正缓存：accountId → playerId（不可变映射，长 TTL）；在途结果：完整 {@link RoleResolve}。
 * <p>命中 → 零 IO 返回（seedDoc=null，冷加载时由 loadSnapshot 按 _id 查最新档）；
 * miss → 在途去重 + 异步 findOne / 创角 / 冲突重查，成功后只沉淀 playerId（绝不缓存 doc，防旧档回退）。
 * 创角当次返回 seedDoc（已含 {@code ownerEpoch=1}），激活侧用内存文档部署，不再二次读库。
 * <p><b>零阻塞</b>：loader 全程 Future 链，发号走 {@link PlayerIdGenerator#nextPlayerIdAsync(int)}
 * （旧 {@code nextPlayerId} 含持锁挂起，禁止进 loader，见 doc §3.3 / §6.1）。
 * <p>Guice JIT 绑定（类上 {@code @Singleton} + 构造器 {@code @Inject}），
 * 多 LoginActor 实例共享同一缓存 → 在途去重跨实例生效。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class AccountIdRoleCache {

    private static final String CACHE_NAME = "login.account_role";
    private static final String COLL_ROLE = "role";
    private static final long MAX_SIZE = 100_000L;
    private static final Duration TTL = Duration.ofHours(24);
    /**
     * 加载超时：必须显著小于 begingame 的 RPC 治理超时 5000ms
     * （`RpcGameService.Call` 接口级 timeout，无方法级覆盖），留预算给
     * Redis token 校验 / PlayerActor 激活 / 回包，见 doc/refactor/43 §12.6。
     * 若后续给 {@code call} 增加方法级超时覆盖（如收紧到 3000ms），此处需同步下调到约其 40%。
     */
    private static final Duration LOAD_TIMEOUT = Duration.ofMillis(2000);

    /** 创角插入时写入的初始 fence，激活部署直接用内存文档，不再二次 {@code $inc ownerEpoch}。 */
    public static final long INITIAL_OWNER_EPOCH = 1L;

    /**
     * 加载结果。{@code seedDoc} 仅创角当次非空（最小文档，含 ownerEpoch），正缓存命中 / 老角色均为 null。
     */
    public record RoleResolve(long playerId, boolean newRole, JsonObject seedDoc) {
        public RoleResolve(long playerId, boolean newRole) {
            this(playerId, newRole, null);
        }
    }

    private static final JsonObject ID_ONLY_FIELDS = new JsonObject().put("_id", 1);

    private final AsyncLoadCache<Long, Long, RoleResolve> cache;

    @Inject
    public AccountIdRoleCache(MongoManagerComponent mongo, PlayerIdGenerator idGen, ServerConfig config) {
        this.cache = AsyncLoadCache.<Long, Long, RoleResolve>builder()
                .name(CACHE_NAME)
                .cache(Caffeine.newBuilder()
                        .maximumSize(MAX_SIZE)
                        .expireAfterWrite(TTL)
                        .recordStats()
                        .build())
                .loader(accountId -> resolveFromDb(mongo, idGen, config, accountId))
                .sifter(RoleResolve::playerId)
                .reviver(pid -> new RoleResolve(pid, false))
                .loadTimeout(LOAD_TIMEOUT)
                .build();
    }

    /** 解析角色：命中零 IO；miss 在途去重 + 异步查/建。 */
    public Future<RoleResolve> resolve(long accountId) {
        Long pid = cache.getIfPresent(accountId);        // 快速路径：零 IO
        if (pid != null) {
            return Future.succeededFuture(new RoleResolve(pid, false));
        }
        return cache.get(accountId);                     // 慢路径：在途去重 + 异步加载
    }

    /** 预留：未来删角色 / 合服迁移。 */
    public void invalidate(long accountId) {
        cache.invalidate(accountId);
    }

    /** loader：全程 Future 链，无任何阻塞调用（遵守 doc/refactor/43 §3.3 契约）。 */
    private static Future<RoleResolve> resolveFromDb(
            MongoManagerComponent mongo, PlayerIdGenerator idGen, ServerConfig config, long accountId) {
        JsonObject q = new JsonObject().put("accountId", accountId);
        var client = mongo.getDefaultClient();
        return client.findOne(COLL_ROLE, q, ID_ONLY_FIELDS).compose(roleDoc -> {
            if (roleDoc != null) {
                return Future.succeededFuture(new RoleResolve(roleDoc.getLong("_id"), false));
            }
            if (config.isForbidCreateRole()) {           // 运行期读取，GM 开关动态生效
                return Future.failedFuture(
                        new GameException(GameError.CREATE_ROLE_FORBIDDEN, "accountId:", accountId));
            }
            // ★ 异步发号（禁止用阻塞的 nextPlayerId，见 doc/refactor/43 §6.1）
            return idGen.nextPlayerIdAsync(config.getServerId()).compose(playerId -> {
                JsonObject newDoc = new JsonObject()
                        .put("_id", playerId)
                        .put("accountId", accountId)
                        .put("zoneId", config.getServerId())
                        .put("createTime", System.currentTimeMillis())
                        .put("ownerEpoch", INITIAL_OWNER_EPOCH);
                return client.insert(COLL_ROLE, newDoc)
                        .map(ignored -> new RoleResolve(playerId, true, newDoc.copy()))
                        .recover(err -> {               // 并发创角兜底：accountId 唯一冲突 → 重查
                            log.warn("创角插入冲突, 重查, accountId: {}, err: {}", accountId, err.getMessage());
                            return client.findOne(COLL_ROLE, q, ID_ONLY_FIELDS).compose(existing ->
                                    existing == null
                                            ? Future.failedFuture(new GameException(GameError.LOGIN_FAIL, "创角失败"))
                                            : Future.succeededFuture(new RoleResolve(
                                                    existing.getLong("_id"), false)));
                        });
            });
        });
    }
}
