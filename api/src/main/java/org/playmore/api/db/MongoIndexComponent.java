package org.playmore.api.db;

import com.google.inject.Inject;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigValue;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.mongo.IndexOptions;
import io.vertx.ext.mongo.MongoClient;
import lombok.extern.log4j.Log4j2;
import org.playmore.common.component.ComponentLifecycle;
import org.playmore.common.config.AppConfig;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * MongoDB 索引引导组件 —— 启动时按配置声明式建立索引（幂等）。
 * <p>
 * <b>为什么需要</b>：MongoDB 只自动索引 {@code _id}。任何按其他字段的查询都会退化为全集合扫描，
 * 在数万文档规模下单次查询就能占满连接池并拖垮整个存档链路。此外 {@code role.accountId}
 * 必须是<b>唯一</b>索引 —— 登录建角逻辑（{@code BeginGameHandler}）依赖插入冲突来兜底并发创角，
 * 没有唯一索引时同一账号会被创建出多个角色。
 * <p>
 * <b>配置格式</b>（application.conf，各服务独立声明）：
 * <pre>
 * mongodb.indexes = [
 *   {
 *     collection = "role"
 *     name = "idx_role_accountId"   # 建议显式命名，便于运维核对与删除
 *     keys = { accountId = 1 }      # 1 升序 / -1 降序；多字段即复合索引，顺序敏感
     *     unique = true                 # 可选，默认 false
     *     sparse = false                # 可选，默认 false
     *     required = true               # 可选，默认 false：核心查询路径索引——缺失即拒绝启动
     *                                   # （三轮评审 P2：大数据量下缺索引会退化为昂贵扫描拖垮链路，
     *                                   #  与 unique 同级 fail-fast；仅用于「缺了就不是性能问题是可用性问题」的索引）
 *     expire-after-seconds = 604800 # 可选，TTL 索引（仅单字段日期类型有效）
 *   }
 * ]
 * </pre>
 * <p>
 * <b>集合引导</b>（可选，{@code mongodb.collections}）：启动时按声明创建集合并指定
 * WiredTiger 块压缩器。block_compressor <b>仅在集合首次创建时生效</b>，已存在集合
 * 不会被修改（幂等跳过）；存量集合换压缩器需运维手工迁移。存档类集合建议 {@code zstd}
 * （字段名重复存储是文档模型的主要体积来源，块压缩可直接砍掉一半以上磁盘与页缓存占用）：
 * <pre>
 * mongodb.collections = [
 *   { name = "role", block-compressor = "zstd" }
 * ]
 * </pre>
 * <p>
 * <b>幂等性</b>：{@code createIndex} 在索引已存在且定义一致时是空操作，可安全地每次启动都执行。
 * 若同名索引存在但定义不同，MongoDB 会报错 —— 此时按告警日志人工处理（改名或先手工 drop），
 * 组件不会自动 drop 线上索引。
 * <p>
     * <b>失败策略</b>：单条索引失败只告警不中断启动（缺索引是性能问题，不是数据正确性问题），
     * 但 {@code unique = true} 的索引失败会中断启动（缺唯一约束会产生脏数据）；
     * {@code required = true} 的索引失败同样中断启动（三轮评审 P2：核心查询路径缺索引
     * 在大数据量下会退化为昂贵扫描拖垮链路——如 chat_msg.ck+mid / chat_msg.pr+ts，属可用性问题）。
 *
 * @author zhangpeng
 */
@Log4j2
public class MongoIndexComponent implements ComponentLifecycle {

    private static final String CONFIG_KEY = "mongodb.indexes";

    /** 集合引导配置键（mongodb.collections，可选）。 */
    private static final String COLLECTIONS_CONFIG_KEY = "mongodb.collections";

    /** 单条索引创建超时（秒）。前台建索引会阻塞集合写入，超时即告警。 */
    private static final long CREATE_TIMEOUT_SECONDS = 60;

    private final MongoManagerComponent mongoManager;

    @Inject
    public MongoIndexComponent(MongoManagerComponent mongoManager) {
        this.mongoManager = mongoManager;
    }

    @Override
    public String name() {
        return "mongo-index";
    }

    @Override
    public void start() {
        MongoClient client = mongoManager.getDefaultClient();

        // 0. 集合引导（先于索引：索引可以挂在空集合上，集合压缩器只能建集合时指定）
        int collections = ensureCollections(client);

        List<? extends Config> entries = AppConfig.hasPath(CONFIG_KEY)
                ? AppConfig.getConfigList(CONFIG_KEY)
                : List.of();
        if (entries.isEmpty()) {
            log.warn("[start] 未声明任何 MongoDB 索引（{}）—— 所有非 _id 查询都将全表扫描", CONFIG_KEY);
            return;
        }

        int created = 0;
        for (Config entry : entries) {
            if (ensureIndex(client, entry)) {
                created++;
            }
        }
        log.info("[start] ==================== {} 组件启动完成, 集合声明 {} 条, 索引声明 {} 条, 索引成功 {} 条 ====================",
                name(), collections, entries.size(), created);
    }

    /**
     * 按声明幂等创建集合并指定 WiredTiger 块压缩器。
     * <p>
     * 集合已存在时跳过（NamespaceExists 是正常幂等路径）——block_compressor 仅在
     * 集合首次创建时生效，存量集合不会被修改；服务端不支持指定压缩器（如未带 zstd
     * 编译的社区版）时仅告警，集合由 MongoDB 在首写时按默认压缩器自动创建。
     *
     * @return 声明的集合条数（无论实际是否新建）
     */
    private int ensureCollections(MongoClient client) {
        List<? extends Config> entries = AppConfig.hasPath(COLLECTIONS_CONFIG_KEY)
                ? AppConfig.getConfigList(COLLECTIONS_CONFIG_KEY)
                : List.of();
        for (Config entry : entries) {
            ensureCollection(client, entry);
        }
        return entries.size();
    }

    /**
     * 创建单个集合（create 命令 + storageEngine.block_compressor）。
     */
    private boolean ensureCollection(MongoClient client, Config entry) {
        String name = entry.getString("name");
        String compressor = entry.hasPath("block-compressor") ? entry.getString("block-compressor") : "zstd";

        // create 命令：storageEngine 选项仅在集合不存在时生效
        JsonObject command = new JsonObject()
                .put("create", name)
                .put("storageEngine", new JsonObject()
                        .put("wiredTiger", new JsonObject()
                                .put("configString", "block_compressor=" + compressor)));

        try {
            client.runCommand("create", command)
                    .toCompletionStage()
                    .toCompletableFuture()
                    .get(CREATE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("[start] 集合就绪: {} (block_compressor={})", name, compressor);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("集合创建被中断: " + name, e);
        } catch (Exception e) {
            String msg = e.getCause() != null ? String.valueOf(e.getCause().getMessage()) : String.valueOf(e.getMessage());
            if (msg.contains("already exists") || msg.contains("NamespaceExists")) {
                // 已存在集合保持现有压缩器；换压缩器需运维手工迁移（导出→重建→导入）
                log.info("[start] 集合已存在（保持现有压缩器）: {}", name);
                return true;
            }
            log.error("[start] 集合创建失败（不中断启动，首写时将按默认压缩器自动创建）: {}, compressor={}, error: {}",
                    name, compressor, msg);
            return false;
        }
    }

    @Override
    public void stop() {
        // 建索引是一次性引导动作，不持有任何需要释放的资源
    }

    /**
     * 建立单条索引。
     *
     * @return true 表示已确保存在
     */
    private boolean ensureIndex(MongoClient client, Config entry) {
        String collection = entry.getString("collection");
        boolean unique = entry.hasPath("unique") && entry.getBoolean("unique");
        boolean required = entry.hasPath("required") && entry.getBoolean("required");
        String indexName = entry.hasPath("name") ? entry.getString("name") : null;

        JsonObject keys = new JsonObject();
        for (Map.Entry<String, ConfigValue> key : entry.getConfig("keys").entrySet()) {
            // HOCON 的 path 表达式会把 "a.b" 解析为嵌套，这里还原为 MongoDB 的点号字段路径
            keys.put(key.getKey().replace("\"", ""), key.getValue().unwrapped());
        }
        if (keys.isEmpty()) {
            log.error("[start] 索引声明缺少 keys, collection: {}, name: {}", collection, indexName);
            return false;
        }

        IndexOptions options = new IndexOptions().unique(unique);
        if (indexName != null) {
            options.name(indexName);
        }
        if (entry.hasPath("sparse")) {
            options.sparse(entry.getBoolean("sparse"));
        }
        if (entry.hasPath("expire-after-seconds")) {
            options.expireAfter(entry.getLong("expire-after-seconds"), TimeUnit.SECONDS);
        }

        try {
            client.createIndexWithOptions(collection, keys, options)
                    .toCompletionStage()
                    .toCompletableFuture()
                    .get(CREATE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info("[start] 索引就绪: {}.{} keys={}, unique={}", collection, indexName, keys.encode(), unique);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("索引创建被中断: " + collection + "." + indexName, e);
        } catch (Exception e) {
            if (unique) {
                // 唯一约束缺失会导致脏数据（如同账号多角色），不允许带病启动
                throw new RuntimeException("唯一索引创建失败，拒绝启动: " + collection + "." + indexName
                        + "（若因历史重复数据导致，需先清理重复再启动）", e);
            }
            if (required) {
                // 核心查询路径索引缺失：大数据量下退化为昂贵扫描拖垮链路（三轮评审 P2）——可用性问题，拒绝带病启动
                throw new RuntimeException("核心索引创建失败，拒绝启动: " + collection + "." + indexName
                        + "（required=true 的索引是可用性前提；若确属临时不可用，请摘除流量后修复再启动）", e);
            }
            log.error("[start] 索引创建失败（不中断启动）: {}.{}, error: {}", collection, indexName, e.getMessage(), e);
            return false;
        }
    }
}
