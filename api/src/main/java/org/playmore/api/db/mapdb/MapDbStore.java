package org.playmore.api.db.mapdb;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.mapdb.DB;
import org.mapdb.DBMaker;
import org.mapdb.HTreeMap;
import org.mapdb.Serializer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * MapDB 存储引擎封装
 * <p>
 * 提供 MapDB 实例的创建、打开、关闭、compact 等基础操作。
 * 使用 mmap 模式提升性能，支持事务模式保证数据一致性。
 * <p>
 * 设计参考：{@code MapDB数据备份与恢复机制_WAL实现参考.md} 第二章
 *
 * @author playmore
 */
public class MapDbStore implements AutoCloseable {

    private static final Logger log = LogManager.getLogger(MapDbStore.class);

    /** 默认初始分配 10MB */
    private static final long DEFAULT_ALLOCATE_START_SIZE = 10 * 1024 * 1024L;
    /** 默认每次增长 10MB */
    private static final long DEFAULT_ALLOCATE_INCREMENT = 10 * 1024 * 1024L;

    private final Path dbFilePath;
    private final boolean enableTransaction;
    private final boolean readOnly;

    private DB db;
    private final ConcurrentHashMap<String, HTreeMap<String, String>> mapCache = new ConcurrentHashMap<>();

    /**
     * 创建 MapDB 存储实例
     *
     * @param dbFilePath        数据库文件路径
     * @param enableTransaction 是否开启事务
     * @param readOnly          是否只读
     */
    public MapDbStore(Path dbFilePath, boolean enableTransaction, boolean readOnly) {
        this.dbFilePath = dbFilePath;
        this.enableTransaction = enableTransaction;
        this.readOnly = readOnly;
    }

    /**
     * 打开数据库
     */
    public void open() throws IOException {
        if (db != null && !db.isClosed()) {
            return;
        }

        Files.createDirectories(dbFilePath.getParent());

        DBMaker.Maker maker = DBMaker.fileDB(dbFilePath.toFile())
                .allocateStartSize(DEFAULT_ALLOCATE_START_SIZE)
                .allocateIncrement(DEFAULT_ALLOCATE_INCREMENT)
                .fileMmapEnable()
                .fileLockDisable()
                .closeOnJvmShutdown();

        if (enableTransaction) {
            maker.transactionEnable();
        }
        if (readOnly) {
            maker.readOnly();
        }

        try {
            db = maker.make();
            if (enableTransaction && !readOnly) {
                db.commit();
            }
            log.info("MapDB 已打开: {}, transaction={}, readOnly={}", dbFilePath, enableTransaction, readOnly);
        } catch (Exception e) {
            // 尝试绕过 checksum 校验（数据可能损坏但仍可读取）
            log.warn("MapDB 打开失败, 尝试绕过 checksum: {}, error: {}", dbFilePath, e.getMessage());
            try {
                maker.checksumHeaderBypass();
                db = maker.make();
                log.info("MapDB 已打开（绕过 checksum）: {}", dbFilePath);
            } catch (Exception e2) {
                // 绕过 checksum 仍失败 = 结构性损坏（典型症状 DBException$GetVoid:
                // Record does not exist，WAL 与主文件状态交错所致）。
                // make() 构造失败时 MapDB 不会关闭底层 Store，mmap 文件句柄会残留，
                // Windows 上残留句柄会阻止上层删除损坏文件 —— 主动触发 GC 释放后，
                // 以 IOException 告知上层走"删库重建 + WAL replay"自愈流程。
                System.gc();
                try {
                    System.runFinalization();
                } catch (Throwable ignored) {
                }
                throw new IOException("MapDB 打开失败, 文件已结构性损坏: " + dbFilePath, e2);
            }
        }
    }

    /**
     * 获取或创建一个 HTreeMap
     *
     * @param mapName map 名称
     * @return HTreeMap 实例
     */
    public HTreeMap<String, String> getOrCreateMap(String mapName) {
        return mapCache.computeIfAbsent(mapName, name -> {
            checkOpen();
            return db.hashMap(name)
                    .keySerializer(Serializer.STRING)
                    .valueSerializer(Serializer.STRING)
                    .createOrOpen();
        });
    }

    /**
     * 写入数据
     */
    public void put(String mapName, String key, String value) {
        getOrCreateMap(mapName).put(key, value);
    }

    /**
     * 读取数据
     */
    public String get(String mapName, String key) {
        return getOrCreateMap(mapName).get(key);
    }

    /**
     * 删除数据
     */
    public void remove(String mapName, String key) {
        getOrCreateMap(mapName).remove(key);
    }

    /**
     * 获取所有 key
     */
    public Set<String> keys(String mapName) {
        return getOrCreateMap(mapName).keySet();
    }

    /**
     * 遍历所有 key-value
     */
    public void forEach(String mapName, java.util.function.BiConsumer<String, String> consumer) {
        getOrCreateMap(mapName).forEach(consumer);
    }

    /**
     * 获取数据条数
     */
    public int size(String mapName) {
        return getOrCreateMap(mapName).size();
    }

    /**
     * 提交事务
     */
    public void commit() {
        if (db != null && !db.isClosed() && enableTransaction) {
            try {
                db.commit();
            } catch (Exception e) {
                log.error("MapDB commit 失败, 执行 rollback: {}", e.getMessage());
                try {
                    db.rollback();
                } catch (Exception re) {
                    log.error("MapDB rollback 也失败: {}", re.getMessage());
                }
            }
        }
    }

    /**
     * 压缩数据库文件（回收空间）
     */
    public void compact() {
        if (db != null && !db.isClosed()) {
            try {
                db.getStore().compact();
                log.info("MapDB compact 完成: {}", dbFilePath);
            } catch (Exception e) {
                log.warn("MapDB compact 失败: {}, error: {}", dbFilePath, e.getMessage());
            }
        }
    }

    /**
     * 数据库是否已打开
     */
    public boolean isOpen() {
        return db != null && !db.isClosed();
    }

    /**
     * 获取数据库文件路径
     */
    public Path getDbFilePath() {
        return dbFilePath;
    }

    @Override
    public void close() {
        if (db != null && !db.isClosed()) {
            try {
                if (enableTransaction && !readOnly) {
                    db.commit();
                }
                db.close();
                log.info("MapDB 已关闭: {}", dbFilePath);
            } catch (Exception e) {
                log.error("MapDB 关闭失败: {}, error: {}", dbFilePath, e.getMessage());
            }
        }
        mapCache.clear();
    }

    private void checkOpen() {
        if (db == null || db.isClosed()) {
            throw new IllegalStateException("MapDB 未打开: " + dbFilePath);
        }
    }

    /**
     * 删除数据库文件（含全部伴随文件）
     * <p>
     * 必须连 MapDB 3.x 的 WAL 文件（{@code <name>.wal.N}）一起删除：
     * 残留的旧 WAL 会在重建的空库上重放，导致"删库重建"后再次损坏。
     */
    public static void deleteDbFile(Path dbFilePath) throws IOException {
        Files.deleteIfExists(dbFilePath);
        // MapDB 2.x 遗留的事务文件
        String base = dbFilePath.getFileName().toString();
        Files.deleteIfExists(dbFilePath.resolveSibling(base + ".p"));
        Files.deleteIfExists(dbFilePath.resolveSibling(base + ".t"));
        // MapDB 3.x StoreWAL 的事务文件: <name>.wal.0 / <name>.wal.1 / ...
        Path parent = dbFilePath.getParent();
        if (parent != null) {
            String walPrefix = base + ".wal.";
            try (var stream = Files.list(parent)) {
                for (Path p : stream.filter(f -> {
                    String name = f.getFileName().toString();
                    if (!name.startsWith(walPrefix)) return false;
                    String suffix = name.substring(walPrefix.length());
                    return !suffix.isEmpty() && suffix.chars().allMatch(Character::isDigit);
                }).toList()) {
                    Files.deleteIfExists(p);
                }
            }
        }
    }
}
