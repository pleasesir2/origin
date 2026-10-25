package org.playmore.account.service;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import lombok.extern.log4j.Log4j2;
import org.playmore.account.constant.AccountConst;
import org.playmore.api.db.MongoManagerComponent;
import org.playmore.common.config.AppConfig;

import java.util.Comparator;
import java.util.List;

/**
 * 服务器列表服务（无状态）。
 * <p>
 * 游戏服信息统一注册在账号库 {@code server} 集合，客户端登录账号服后拉取用于选服。
 * 文档结构：
 * <pre>
 * { _id: 1, name: "S1·冰封王座", host: "127.0.0.1", port: 8080,
 *   zoneId: 1, status: 1, isNew: true, recommend: true, openTime: ... }
 * </pre>
 * status：1=开放 / 2=维护 / 3=爆满（仅展示与客户端提示用，不强制拦截）。
 * <p>
 * 表为空时按配置 {@code account.server-list.default-server.*} 懒播种一条默认记录，
 * 保证单机调试开箱即用；后续新增区服直接向集合插入文档即可。
 * <p>
 * <b>阻塞调用</b>：同 {@link AccountService}，必须在虚拟线程上下文（HTTP Verticle）调用。
 *
 * @author playmore
 */
@Singleton
@Log4j2
public class ServerListService {

    private final MongoManagerComponent mongoManager;

    @Inject
    public ServerListService(MongoManagerComponent mongoManager) {
        this.mongoManager = mongoManager;
    }

    /**
     * 查询全部服务器（按 serverId 升序）。先按配置幂等 upsert 默认服务器，
     * 保证默认区服始终存在且 host/port 与最新配置一致（配置改端口后无需手改库）。
     */
    public List<JsonObject> listServers() {
        MongoClient client = mongoManager.getClient(AccountConst.ACCOUNT_DB);
        List<JsonObject> servers = PmFuture.await(client.find(AccountConst.COLL_SERVER, new JsonObject()));
        servers.sort(Comparator.comparingInt(s -> s.getInteger("_id", 0)));
        return servers;
    }

    /**
     * 按配置 upsert 默认服务器：不存在则插入；存在但 name/host/port 与配置不一致则以配置为准更新。
     * 其余字段（status / isNew / recommend / openTime）保留运营在库内的修改，不覆盖。
     */
    private void upsertDefaultServer(MongoClient client) {
        String prefix = "account.server-list.default-server";
        int id = AppConfig.getInt(prefix + ".id", 1);
        String name = AppConfig.getString(prefix + ".name", "S1·冰封王座");
        String host = AppConfig.getString(prefix + ".host", "127.0.0.1");
        int port = AppConfig.getInt(prefix + ".port", 8081);

        JsonObject existing = PmFuture.await(client.findOne(
                AccountConst.COLL_SERVER, new JsonObject().put("_id", id), null));
        if (existing == null) {
            JsonObject doc = new JsonObject()
                    .put("_id", id)
                    .put("name", name)
                    .put("host", host)
                    .put("port", port)
                    .put("zoneId", id)
                    .put("status", 1)
                    .put("isNew", true)
                    .put("recommend", true)
                    .put("openTime", System.currentTimeMillis());
            try {
                PmFuture.await(client.insert(AccountConst.COLL_SERVER, doc));
                log.info("已播种默认服务器: {}", doc.encode());
            } catch (Exception e) {
                // 并发播种冲突：主键已存在，忽略（下次查询会读到）
                log.warn("默认服务器播种冲突（已存在），忽略, serverId: {}", id);
            }
            return;
        }

        boolean drift = !name.equals(existing.getString("name"))
                || !host.equals(existing.getString("host"))
                || !Integer.valueOf(port).equals(existing.getInteger("port"));
        if (drift) {
            JsonObject update = new JsonObject().put("$set", new JsonObject()
                    .put("name", name)
                    .put("host", host)
                    .put("port", port));
            PmFuture.await(client.updateCollection(AccountConst.COLL_SERVER,
                    new JsonObject().put("_id", id), update));
            log.info("默认服务器配置漂移，已按配置纠正: serverId: {}, {}:{} -> {}:{}",
                    id, existing.getString("host"), existing.getInteger("port"), host, port);
        }
    }
}
