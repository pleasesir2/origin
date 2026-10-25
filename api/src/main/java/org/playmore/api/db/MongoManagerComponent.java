package org.playmore.api.db;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.MongoClient;
import lombok.Getter;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;
import org.playmore.common.util.VertxHolder;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * MongoDB 统一连接管理器（替代 DataSourceManager + MyBatisPlusInitializer）
 * <p>
 * 所有服务共享一个 MongoClient 实例（底层连接池由 MongoDB driver 管理），
 * 通过切换 database name 访问不同服/不同业务的数据。
 * </p>
 * <p>
 * 配置示例（application.conf）：
 * <pre>
 * mongodb {
 *   connection_string = "mongodb://localhost:27017"
 *   db_name = "playmore_game"    # 默认数据库
 *   maxPoolSize = 50
 *   minPoolSize = 5
 *   maxIdleTimeMS = 300000
 *   connectTimeoutMS = 10000
 *   socketTimeoutMS = 60000
 * }
 * </pre>
 *
 * @author zhangpeng
 */
@Log4j2
public class MongoManagerComponent implements ComponentLifecycle {

    /**
     * 共享的 MongoClient（底层连接池由 driver 管理，可访问任意 database）
     */
    @Getter
    private MongoClient sharedClient;

    /**
     * 按 database 名称缓存的 MongoClient（使用 createShared 实现连接池共享）
     */
    private final Map<String, MongoClient> clientMap = new ConcurrentHashMap<>();

    /**
     * 默认数据库名称
     */
    @Getter
    private String defaultDbName;

    /**
     * MongoDB 配置
     */
    private JsonObject mongoConfig;

    /**
     * Vert.x 实例
     */
    private Vertx vertx;

    @Override
    public String name() {
        return "mongo-manager";
    }

    /**
     * 组件启动：初始化 MongoDB 连接管理器
     */
    @Override
    public void start() {
        this.vertx = VertxHolder.vertx;
        this.mongoConfig = AppConfig.getJsonObject("mongodb");
        this.defaultDbName = mongoConfig.getString("db_name", "playmore");

        // 创建默认的共享客户端
        this.sharedClient = MongoClient.createShared(vertx, mongoConfig, "default");
        clientMap.put(defaultDbName, sharedClient);
        log.info("[start] MongoDB 连接管理器初始化完成, 默认数据库: {}", defaultDbName);
    }

    /**
     * 获取指定数据库的 MongoClient
     * <p>
     * 通过替换 db_name 配置项创建新的 MongoClient，
     * 底层连接池通过 createShared 的 dataSourceName 参数复用。
     *
     * @param dbName 数据库名称（如 "playmore_s1001"、"playmore_chat"）
     * @return MongoClient 实例
     */
    public MongoClient getClient(String dbName) {
        return clientMap.computeIfAbsent(dbName, name -> {
            JsonObject dbConfig = mongoConfig.copy().put("db_name", name);
            MongoClient client = MongoClient.createShared(vertx, dbConfig, name);
            log.info("MongoDB 客户端已创建, database: {}", name);
            return client;
        });
    }

    /**
     * 获取默认数据库的 MongoClient
     *
     * @return 默认 MongoClient
     */
    public MongoClient getDefaultClient() {
        return sharedClient;
    }

    /**
     * 获取指定服务器的数据库名称
     * <p>
     * 赛季滚服模式下的命名规范：
     * - 母服数据库：playmore_home
     * - 赛季数据库：playmore_season_{seasonId}
     * - 聊天数据库：playmore_chat
     * - 静态配置库：playmore_static
     *
     * @param serverId 服务器 ID
     * @return 数据库名称
     */
    public static String serverDbName(int serverId) {
        return "playmore_s" + serverId;
    }

    /**
     * 获取赛季数据库名称
     *
     * @param seasonId 赛季 ID
     * @return 赛季数据库名称
     */
    public static String seasonDbName(int seasonId) {
        return "playmore_season_" + seasonId;
    }

    /**
     * 组件停止：关闭所有 MongoClient 连接
     */
    @Override
    public void stop() {
        clientMap.forEach((name, client) -> {
            try {
                client.close();
                log.info("MongoDB 客户端已关闭, database: {}", name);
            } catch (Exception e) {
                log.error("关闭 MongoDB 客户端失败, database: {}", name, e);
            }
        });
        clientMap.clear();
        log.info("[stop] ==================== {} 组件停止完成====================", name());
    }

    /**
     * 关闭所有 MongoClient 连接（兼容旧代码，推荐使用 stop()）
     *
     * @deprecated 使用 {@link #stop()} 代替，由 ComponentLifecycle 统一管理
     */
    @Deprecated
    public void shutdown() {
        stop();
    }
}
