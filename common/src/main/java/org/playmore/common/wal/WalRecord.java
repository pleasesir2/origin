package org.playmore.common.wal;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

/**
 * WAL（Write-Ahead Log）记录
 * <p>
 * 二进制帧格式：
 * <pre>
 * ┌──────────┬──────────┬──────────┬──────────┬──────────┬──────────┬──────────┬──────────┐
 * │ totalLen │ version  │  txnId   │   type   │timestamp │  key     │  value   │  crc32   │
 * │ 4 bytes  │ 2 bytes  │ 8 bytes  │  1 byte  │ 8 bytes  │ 变长     │  变长    │ 4 bytes  │
 * └──────────┴──────────┴──────────┴──────────┴──────────┴──────────┴──────────┴──────────┘
 * </pre>
 * <p>
 * 设计要点：
 * <ul>
 *   <li>totalLen 在帧头，便于跳过损坏记录</li>
 *   <li>CRC32 校验整个 payload（version ~ value），保证数据完整性</li>
 *   <li>key/value 使用 UTF-8 编码的 JSON 字符串（兼容 MongoDB JsonObject）</li>
 * </ul>
 *
 * @author playmore
 */
public record WalRecord(
        short version,
        long txnId,
        byte type,
        long timestamp,
        String key,
        String value
) {
    /** 当前 WAL 记录版本 */
    public static final short CURRENT_VERSION = 1;

    /** 事件类型：插入/更新 */
    public static final byte TYPE_PUT = 1;
    /** 事件类型：删除 */
    public static final byte TYPE_DELETE = 2;
    /** 事件类型：Checkpoint 标记（value 为空） */
    public static final byte TYPE_CHECKPOINT = 3;
    /** 事件类型：增量 $set 更新（value 为脏字段集 JSON，重放时需按 key 合并） */
    public static final byte TYPE_PUT_DELTA = 4;

    /**
     * 创建 PUT 记录
     */
    public static WalRecord put(long txnId, String key, String value) {
        return new WalRecord(CURRENT_VERSION, txnId, TYPE_PUT, System.currentTimeMillis(), key, value);
    }

    /**
     * 创建 PUT_DELTA 记录（增量 $set 更新）。
     * <p>
     * 与 {@link #put} 的区别：value 只包含变更字段子集，重放端必须按 key
     * 合并多条增量后再应用（或与全量 PUT 合并），不能逐条整体 Replace。
     */
    public static WalRecord putDelta(long txnId, String key, String value) {
        return new WalRecord(CURRENT_VERSION, txnId, TYPE_PUT_DELTA, System.currentTimeMillis(), key, value);
    }

    /**
     * 创建 DELETE 记录
     */
    public static WalRecord delete(long txnId, String key) {
        return new WalRecord(CURRENT_VERSION, txnId, TYPE_DELETE, System.currentTimeMillis(), key, "");
    }

    /**
     * 创建 CHECKPOINT 标记记录
     */
    public static WalRecord checkpoint(long txnId) {
        return new WalRecord(CURRENT_VERSION, txnId, TYPE_CHECKPOINT, System.currentTimeMillis(), "", "");
    }

    /**
     * 序列化写入输出流（同步写入，调用方负责 flush/sync）
     *
     * @param out 数据输出流
     * @throws IOException 写入失败
     */
    public void writeTo(DataOutputStream out) throws IOException {
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);

        // 计算 payload 长度（不含 totalLen 和 crc32）
        // version(2) + txnId(8) + type(1) + timestamp(8) + keyLen(4) + key + valueLen(4) + value
        int payloadLen = 2 + 8 + 1 + 8 + 4 + keyBytes.length + 4 + valueBytes.length;
        int totalLen = payloadLen + 4; // + crc32(4)

        // 计算 CRC32（覆盖 payload 部分）
        CRC32 crc = new CRC32();
        crc.update(shortToBytes(version));
        crc.update(longToBytes(txnId));
        crc.update(type);
        crc.update(longToBytes(timestamp));
        crc.update(intToBytes(keyBytes.length));
        crc.update(keyBytes);
        crc.update(intToBytes(valueBytes.length));
        crc.update(valueBytes);

        // 写入帧
        out.writeInt(totalLen);
        out.writeShort(version);
        out.writeLong(txnId);
        out.writeByte(type);
        out.writeLong(timestamp);
        out.writeInt(keyBytes.length);
        out.write(keyBytes);
        out.writeInt(valueBytes.length);
        out.write(valueBytes);
        out.writeInt((int) crc.getValue());
    }

    /**
     * 从输入流反序列化一条 WAL 记录
     *
     * @param in 数据输入流
     * @return WAL 记录，如果 CRC 校验失败返回 null
     * @throws IOException 读取失败或流结束
     */
    public static WalRecord readFrom(DataInputStream in) throws IOException {
        int totalLen = in.readInt();
        if (totalLen <= 0) {
            throw new IOException("无效的 WAL 记录长度: " + totalLen);
        }

        short ver = in.readShort();
        long txn = in.readLong();
        byte tp = in.readByte();
        long ts = in.readLong();

        int keyLen = in.readInt();
        if (keyLen < 0 || keyLen > 10 * 1024 * 1024) { // 10MB 上限保护
            throw new IOException("无效的 key 长度: " + keyLen);
        }
        byte[] keyBytes = new byte[keyLen];
        in.readFully(keyBytes);

        int valueLen = in.readInt();
        if (valueLen < 0 || valueLen > 100 * 1024 * 1024) { // 100MB 上限保护
            throw new IOException("无效的 value 长度: " + valueLen);
        }
        byte[] valueBytes = new byte[valueLen];
        in.readFully(valueBytes);

        int storedCrc = in.readInt();

        // 校验 CRC32
        CRC32 crc = new CRC32();
        crc.update(shortToBytes(ver));
        crc.update(longToBytes(txn));
        crc.update(tp);
        crc.update(longToBytes(ts));
        crc.update(intToBytes(keyLen));
        crc.update(keyBytes);
        crc.update(intToBytes(valueLen));
        crc.update(valueBytes);

        if ((int) crc.getValue() != storedCrc) {
            return null; // CRC 校验失败，记录损坏
        }

        return new WalRecord(
                ver, txn, tp, ts,
                new String(keyBytes, StandardCharsets.UTF_8),
                new String(valueBytes, StandardCharsets.UTF_8)
        );
    }

    // ======================== 工具方法 ========================

    private static byte[] shortToBytes(short v) {
        return new byte[]{(byte) (v >> 8), (byte) v};
    }

    private static byte[] intToBytes(int v) {
        return new byte[]{(byte) (v >> 24), (byte) (v >> 16), (byte) (v >> 8), (byte) v};
    }

    private static byte[] longToBytes(long v) {
        return new byte[]{
                (byte) (v >> 56), (byte) (v >> 48), (byte) (v >> 40), (byte) (v >> 32),
                (byte) (v >> 24), (byte) (v >> 16), (byte) (v >> 8), (byte) v
        };
    }
}
