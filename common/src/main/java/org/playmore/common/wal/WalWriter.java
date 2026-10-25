package org.playmore.common.wal;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * WAL 写入器 —— 同步写入 + fsync 保证数据持久化
 * <p>
 * 核心设计：
 * <ul>
 *   <li><b>先写 WAL 再写业务数据</b>（Write-Ahead），宕机时可从 WAL 恢复</li>
 *   <li>每条记录写入后立即 {@code flush() + sync()}，保证落盘</li>
 *   <li>支持 Group Commit：批量写入多条记录后统一 sync，减少 fsync 次数</li>
 *   <li>文件轮转：超过 {@link #maxFileSize} 后自动切换到新文件</li>
 * </ul>
 *
 * @author playmore
 */
public class WalWriter implements AutoCloseable {

    private static final Logger log = LogManager.getLogger(WalWriter.class);

    /** 默认单个 WAL 文件最大 256MB */
    private static final long DEFAULT_MAX_FILE_SIZE = 256 * 1024 * 1024L;

    /** WAL 文件目录 */
    private final Path walDir;
    /** WAL 文件名前缀 */
    private final String prefix;
    /** 单个 WAL 文件最大字节数 */
    private final long maxFileSize;
    /** 全局递增事务 ID */
    private final AtomicLong txnIdGen;
    /** 写入锁（保证多线程安全） */
    private final ReentrantLock writeLock = new ReentrantLock();

    /** 当前 WAL 文件索引 */
    private volatile int currentFileIndex;
    /** 当前输出流 */
    private DataOutputStream currentOut;
    /** 当前文件描述符（用于 fsync） */
    private FileOutputStream currentFos;
    /** 当前文件已写入字节数 */
    private long currentFileSize;
    /** 是否已关闭 */
    private volatile boolean closed;

    /**
     * 创建 WAL 写入器
     *
     * @param walDir  WAL 文件存放目录
     * @param prefix  文件名前缀（如 "player_wal"）
     * @param maxFileSize 单个文件最大字节数
     */
    public WalWriter(Path walDir, String prefix, long maxFileSize) {
        this.walDir = walDir;
        this.prefix = prefix;
        this.maxFileSize = maxFileSize > 0 ? maxFileSize : DEFAULT_MAX_FILE_SIZE;
        this.txnIdGen = new AtomicLong(0);
        this.closed = false;

        try {
            Files.createDirectories(walDir);
            // 从索引文件恢复当前文件索引
            this.currentFileIndex = loadFileIndex();
            openCurrentFile();
        } catch (IOException e) {
            throw new UncheckedIOException("初始化 WAL 写入器失败, dir=" + walDir, e);
        }
    }

    public WalWriter(Path walDir, String prefix) {
        this(walDir, prefix, DEFAULT_MAX_FILE_SIZE);
    }

    /**
     * 写入一条 WAL 记录（同步 + fsync）
     *
     * @param record WAL 记录
     * @return 分配的事务 ID
     * @throws IOException 写入失败
     */
    public long write(WalRecord record) throws IOException {
        writeLock.lock();
        try {
            checkNotClosed();
            // 检查是否需要轮转文件
            checkRotate();
            record.writeTo(currentOut);
            currentOut.flush();
            currentFos.getFD().sync(); // 关键：强制刷盘
            currentFileSize = currentFos.getChannel().position();
            return record.txnId();
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 批量写入 WAL 记录（Group Commit，只在最后一条 sync）
     *
     * @param records WAL 记录数组
     * @throws IOException 写入失败
     */
    public void writeBatch(WalRecord... records) throws IOException {
        if (records == null || records.length == 0) return;
        writeLock.lock();
        try {
            checkNotClosed();
            for (WalRecord record : records) {
                checkRotate();
                record.writeTo(currentOut);
            }
            // 批量写入后统一 flush + sync
            currentOut.flush();
            currentFos.getFD().sync();
            currentFileSize = currentFos.getChannel().position();
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * 写入 Checkpoint 标记
     * <p>
     * Checkpoint 表示此前的所有 WAL 记录已被安全持久化到主存储（MongoDB），
     * 恢复时只需 replay checkpoint 之后的记录。
     *
     * @return checkpoint 的事务 ID
     * @throws IOException 写入失败
     */
    public long writeCheckpoint() throws IOException {
        long txnId = txnIdGen.incrementAndGet();
        WalRecord cp = WalRecord.checkpoint(txnId);
        write(cp);
        return txnId;
    }

    /**
     * 截断 WAL：删除指定索引之前的所有 WAL 文件
     * <p>
     * 在 Checkpoint 成功后调用，释放已不需要的旧 WAL 文件。
     *
     * @param beforeFileIndex 删除此索引之前的文件（不含此索引）
     */
    public void truncateBefore(int beforeFileIndex) {
        for (int i = 0; i < beforeFileIndex; i++) {
            Path walFile = walFilePath(i);
            try {
                if (Files.exists(walFile)) {
                    Files.delete(walFile);
                    log.info("已删除旧 WAL 文件: {}", walFile);
                }
            } catch (IOException e) {
                log.warn("删除旧 WAL 文件失败: {}, error: {}", walFile, e.getMessage());
            }
        }
    }

    /**
     * 获取下一个事务 ID
     */
    public long nextTxnId() {
        return txnIdGen.incrementAndGet();
    }

    /**
     * 获取当前文件索引
     */
    public int getCurrentFileIndex() {
        return currentFileIndex;
    }

    /**
     * 获取 WAL 目录
     */
    public Path getWalDir() {
        return walDir;
    }

    /**
     * 获取文件名前缀
     */
    public String getPrefix() {
        return prefix;
    }

    @Override
    public void close() throws IOException {
        writeLock.lock();
        try {
            if (closed) return;
            closed = true;
            closeCurrentFile();
            saveFileIndex();
        } finally {
            writeLock.unlock();
        }
    }

    // ======================== 内部方法 ========================

    private void checkNotClosed() throws IOException {
        if (closed) {
            throw new IOException("WAL 写入器已关闭");
        }
    }

    private void checkRotate() throws IOException {
        if (currentFileSize >= maxFileSize) {
            log.info("WAL 文件轮转: {} -> {}, 当前大小: {}",
                    currentFileIndex, currentFileIndex + 1, currentFileSize);
            closeCurrentFile();
            currentFileIndex++;
            saveFileIndex();
            openCurrentFile();
        }
    }

    private void openCurrentFile() throws IOException {
        Path walFile = walFilePath(currentFileIndex);
        this.currentFos = new FileOutputStream(walFile.toFile(), true); // 追加模式
        this.currentOut = new DataOutputStream(new BufferedOutputStream(currentFos, 8192));
        this.currentFileSize = walFile.toFile().length();
    }

    private void closeCurrentFile() throws IOException {
        if (currentOut != null) {
            try {
                currentOut.flush();
                currentFos.getFD().sync();
            } catch (IOException e) {
                log.warn("关闭 WAL 文件时 flush 失败: {}", e.getMessage());
            }
            currentOut.close();
            currentOut = null;
            currentFos = null;
        }
    }

    /**
     * WAL 文件路径：{walDir}/{prefix}.{index}.wal
     */
    Path walFilePath(int index) {
        return walDir.resolve(prefix + "." + index + ".wal");
    }

    /**
     * 索引文件路径：{walDir}/{prefix}.index
     */
    private Path indexFilePath() {
        return walDir.resolve(prefix + ".index");
    }

    private int loadFileIndex() throws IOException {
        Path indexFile = indexFilePath();
        if (Files.exists(indexFile)) {
            String content = Files.readString(indexFile).trim();
            try {
                return Integer.parseInt(content);
            } catch (NumberFormatException e) {
                log.warn("WAL 索引文件格式错误, 重置为 0: {}", indexFile);
            }
        }
        return 0;
    }

    private void saveFileIndex() throws IOException {
        Path indexFile = indexFilePath();
        Files.writeString(indexFile, String.valueOf(currentFileIndex),
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.SYNC);
    }
}
