package org.playmore.common.wal;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import java.util.stream.Stream;

/**
 * WAL 读取器 —— 从 WAL 文件中顺序读取记录，支持 replay
 * <p>
 * 核心功能：
 * <ul>
 *   <li>从指定文件索引开始读取所有 WAL 文件</li>
 *   <li>CRC32 校验失败的记录自动跳过（截断恢复）</li>
 *   <li>支持从最后一个 Checkpoint 之后开始 replay</li>
 *   <li>支持过滤器（按 key / type / timestamp 过滤）</li>
 * </ul>
 *
 * @author playmore
 */
public class WalReader {

    private static final Logger log = LogManager.getLogger(WalReader.class);

    private final Path walDir;
    private final String prefix;

    public WalReader(Path walDir, String prefix) {
        this.walDir = walDir;
        this.prefix = prefix;
    }

    /**
     * 读取从 startFileIndex 开始的所有 WAL 记录
     *
     * @param startFileIndex 起始文件索引
     * @return WAL 记录列表（按写入顺序）
     */
    public List<WalRecord> readAll(int startFileIndex) {
        return readAll(startFileIndex, _ -> true);
    }

    /**
     * 读取从 startFileIndex 开始的所有 WAL 记录（带过滤器）
     *
     * @param startFileIndex 起始文件索引
     * @param filter         记录过滤器
     * @return 满足过滤条件的 WAL 记录列表
     */
    public List<WalRecord> readAll(int startFileIndex, Predicate<WalRecord> filter) {
        List<WalRecord> records = new ArrayList<>();
        // 截断后 0 号段可能已经不在，中间也可能有空洞。按目录里真实存在的段号升序读，
        // 不能从 start 起碰到第一个缺失文件就停。
        for (int fileIndex : segmentIndicesFrom(Math.max(startFileIndex, 0))) {
            List<WalRecord> fileRecords = readFile(walFilePath(fileIndex));
            for (WalRecord record : fileRecords) {
                if (filter.test(record)) {
                    records.add(record);
                }
            }
        }
        return records;
    }

    /** 目录中 {@code prefix.index.wal} 且 index &gt;= start 的段号，升序。 */
    private int[] segmentIndicesFrom(int start) {
        if (!Files.isDirectory(walDir)) {
            return new int[0];
        }
        String dot = ".";
        String suffix = ".wal";
        try (Stream<Path> files = Files.list(walDir)) {
            return files
                    .map(path -> path.getFileName().toString())
                    .filter(name -> name.startsWith(prefix + dot) && name.endsWith(suffix))
                    .map(name -> name.substring(prefix.length() + 1, name.length() - suffix.length()))
                    .mapToInt(text -> {
                        try {
                            return Integer.parseInt(text);
                        } catch (NumberFormatException e) {
                            return -1;
                        }
                    })
                    .filter(index -> index >= start)
                    .sorted()
                    .toArray();
        } catch (IOException e) {
            log.warn("列举 WAL 段失败, dir={}, error={}", walDir, e.getMessage());
            return new int[0];
        }
    }

    /**
     * 读取从最后一个 Checkpoint 之后的所有 WAL 记录
     * <p>
     * 恢复流程：
     * <ol>
     *   <li>读取所有 WAL 记录</li>
     *   <li>找到最后一个 TYPE_CHECKPOINT 记录</li>
     *   <li>返回 checkpoint 之后的所有非 checkpoint 记录</li>
     * </ol>
     *
     * @param startFileIndex 起始文件索引
     * @return checkpoint 之后的 WAL 记录列表
     */
    public List<WalRecord> readSinceLastCheckpoint(int startFileIndex) {
        List<WalRecord> allRecords = readAll(startFileIndex);
        if (allRecords.isEmpty()) {
            return allRecords;
        }

        // 找到最后一个 checkpoint 的位置
        int lastCheckpointIndex = -1;
        for (int i = allRecords.size() - 1; i >= 0; i--) {
            if (allRecords.get(i).type() == WalRecord.TYPE_CHECKPOINT) {
                lastCheckpointIndex = i;
                break;
            }
        }

        if (lastCheckpointIndex < 0) {
            // 没有 checkpoint，返回所有非 checkpoint 记录
            return allRecords.stream()
                    .filter(r -> r.type() != WalRecord.TYPE_CHECKPOINT)
                    .toList();
        }

        // 返回 checkpoint 之后的非 checkpoint 记录
        return allRecords.subList(lastCheckpointIndex + 1, allRecords.size()).stream()
                .filter(r -> r.type() != WalRecord.TYPE_CHECKPOINT)
                .toList();
    }

    /**
     * 检查是否存在未 checkpoint 的 WAL 记录（用于启动时判断是否需要恢复）
     *
     * @param startFileIndex 起始文件索引
     * @return true 表示有未恢复的记录
     */
    public boolean hasUncheckpointedRecords(int startFileIndex) {
        return !readSinceLastCheckpoint(startFileIndex).isEmpty();
    }

    /**
     * 读取单个 WAL 文件中的所有记录
     *
     * @param walFile WAL 文件路径
     * @return 记录列表
     */
    public List<WalRecord> readFile(Path walFile) {
        List<WalRecord> records = new ArrayList<>();
        if (!Files.exists(walFile)) {
            return records;
        }

        try (DataInputStream in = new DataInputStream(
                new BufferedInputStream(new FileInputStream(walFile.toFile()), 8192))) {
            while (in.available() > 0) {
                try {
                    WalRecord record = WalRecord.readFrom(in);
                    if (record != null) {
                        records.add(record);
                    } else {
                        // CRC 校验失败，停止读取（后续数据可能损坏）
                        log.warn("WAL 记录 CRC 校验失败, 停止读取: {}, 已读取 {} 条", walFile, records.size());
                        break;
                    }
                } catch (EOFException e) {
                    // 文件读取完毕（正常结束）
                    break;
                } catch (IOException e) {
                    // 读取异常，停止读取
                    log.warn("WAL 记录读取异常, 停止读取: {}, 已读取 {} 条, error: {}",
                            walFile, records.size(), e.getMessage());
                    break;
                }
            }
        } catch (IOException e) {
            log.error("打开 WAL 文件失败: {}, error: {}", walFile, e.getMessage());
        }

        return records;
    }

    /**
     * WAL 文件路径（与 WalWriter 保持一致）
     */
    private Path walFilePath(int index) {
        return walDir.resolve(prefix + "." + index + ".wal");
    }
}
