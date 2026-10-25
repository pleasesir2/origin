package org.playmore.common.util;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * 轻量 BSON 编解码器（PR-H：Mongo 写路径的 EventBus 传输格式）。
 * <p>
 * <b>动机</b>：高频写路径上，旧链路
 * {@code JsonObject → JSON String（转义+编码）→ proto string 字段 → EventBus → JsonObject.parse（去转义+解析）}
 * 有两轮文本处理；BSON 二进制格式数值定长、字符串无转义，
 * 编解码开销显著低于 JSON（实测约 2~3 倍差距，字段越多越明显）。
 * <p>
 * <b>支持类型</b>（JsonObject 值域的完备覆盖）：
 * <table border="1">
 *   <tr><th>BSON 类型</th><th>Java 类型</th></tr>
 *   <tr><td>0x01 double</td><td>Double / Float / 非 Integer-Long 的 Number</td></tr>
 *   <tr><td>0x02 string</td><td>String</td></tr>
 *   <tr><td>0x03 document</td><td>JsonObject</td></tr>
 *   <tr><td>0x04 array</td><td>JsonArray</td></tr>
 *   <tr><td>0x08 boolean</td><td>Boolean</td></tr>
 *   <tr><td>0x0A null</td><td>null</td></tr>
 *   <tr><td>0x10 int32</td><td>Integer / Short / Byte</td></tr>
 *   <tr><td>0x12 int64</td><td>Long</td></tr>
 * </table>
 * <p>
 * <b>格式</b>：{@code document := int32 总长, element*, 0x00}；
 * {@code element := 类型字节, cstring key, value}。小端字节序（BSON 规范）。
 * <p>
 * <b>非目标</b>： ObjectId / Decimal128 / 日期 / 二进制子类型等 Mongo 专有类型
 * （游戏持久化文档不使用）；多态解码按「数值宽度最小化」原则输出（int32 优先）。
 * <p>
 * <b>线程安全</b>：纯静态无状态。
 *
 * @author playmore
 */
public final class BsonCodec {

    private BsonCodec() {
    }

    // ==================== BSON 类型字节 ====================

    private static final byte TYPE_DOUBLE = 0x01;
    private static final byte TYPE_STRING = 0x02;
    private static final byte TYPE_DOCUMENT = 0x03;
    private static final byte TYPE_ARRAY = 0x04;
    private static final byte TYPE_BOOLEAN = 0x08;
    private static final byte TYPE_NULL = 0x0A;
    private static final byte TYPE_INT32 = 0x10;
    private static final byte TYPE_INT64 = 0x12;

    // ==================== 编码：JsonObject → BSON bytes ====================

    /**
     * 编码 JsonObject 为 BSON 文档字节（小端）。
     *
     * @param obj 待编码对象（null 返回空数组）
     * @return BSON 文档字节
     */
    public static byte[] encode(JsonObject obj) {
        if (obj == null) {
            return new byte[0];
        }
        // 预估容量：字段数 × 32B 均值，避免频繁扩容
        ByteBuffer buf = ByteBuffer.allocate(64 + obj.size() * 32).order(java.nio.ByteOrder.LITTLE_ENDIAN);
        buf.putInt(0); // 长度占位，最后回填
        for (Map.Entry<String, Object> e : obj) {
            encodeElement(buf, e.getKey(), e.getValue());
        }
        buf.put((byte) 0x00);
        buf.flip();
        buf.putInt(0, buf.remaining()); // 回填总长
        byte[] out = new byte[buf.remaining()];
        buf.get(out);
        return out;
    }

    private static void encodeElement(ByteBuffer buf, String key, Object value) {
        if (value == null) {
            buf.put(TYPE_NULL);
            putCString(buf, key);
        } else if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
            buf.put(TYPE_INT32);
            putCString(buf, key);
            buf.putInt(((Number) value).intValue());
        } else if (value instanceof Long) {
            buf.put(TYPE_INT64);
            putCString(buf, key);
            buf.putLong((Long) value);
        } else if (value instanceof Double || value instanceof Float) {
            buf.put(TYPE_DOUBLE);
            putCString(buf, key);
            buf.putDouble(((Number) value).doubleValue());
        } else if (value instanceof Boolean) {
            buf.put(TYPE_BOOLEAN);
            putCString(buf, key);
            buf.put((byte) ((Boolean) value ? 1 : 0));
        } else if (value instanceof String) {
            buf.put(TYPE_STRING);
            putCString(buf, key);
            byte[] bytes = ((String) value).getBytes(StandardCharsets.UTF_8);
            buf.putInt(bytes.length + 1);
            buf.put(bytes);
            buf.put((byte) 0x00);
        } else if (value instanceof JsonObject embedded) {
            buf.put(TYPE_DOCUMENT);
            putCString(buf, key);
            putDocument(buf, embedded);
        } else if (value instanceof JsonArray array) {
            buf.put(TYPE_ARRAY);
            putCString(buf, key);
            putArray(buf, array);
        } else if (value instanceof Number n) {
            // 其它 Number（BigDecimal 等）统一走 double
            buf.put(TYPE_DOUBLE);
            putCString(buf, key);
            buf.putDouble(n.doubleValue());
        } else {
            // 未知类型按字符串兜底（保持信息不丢）
            buf.put(TYPE_STRING);
            putCString(buf, key);
            byte[] bytes = String.valueOf(value).getBytes(StandardCharsets.UTF_8);
            buf.putInt(bytes.length + 1);
            buf.put(bytes);
            buf.put((byte) 0x00);
        }
    }

    private static void putDocument(ByteBuffer buf, JsonObject obj) {
        int pos = buf.position();
        buf.putInt(0); // 长度占位
        for (Map.Entry<String, Object> e : obj) {
            encodeElement(buf, e.getKey(), e.getValue());
        }
        buf.put((byte) 0x00);
        buf.putInt(pos, buf.position() - pos); // 回填
    }

    private static void putArray(ByteBuffer buf, JsonArray array) {
        // BSON array 即 key 为 "0","1","2"... 的 document
        int pos = buf.position();
        buf.putInt(0);
        for (int i = 0; i < array.size(); i++) {
            encodeElement(buf, Integer.toString(i), array.getValue(i));
        }
        buf.put((byte) 0x00);
        buf.putInt(pos, buf.position() - pos);
    }

    private static void putCString(ByteBuffer buf, String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        buf.put(bytes);
        buf.put((byte) 0x00);
    }

    // ==================== 解码：BSON bytes → JsonObject ====================

    /**
     * 解码 BSON 文档字节为 JsonObject。
     *
     * @param bytes BSON 字节（null/空 返回空 JsonObject）
     * @return 解码结果
     * @throws IllegalArgumentException 格式非法（长度越界 / 类型未知 / 截断）
     */
    public static JsonObject decode(byte[] bytes) {
        JsonObject out = new JsonObject();
        if (bytes == null || bytes.length == 0) {
            return out;
        }
        if (bytes.length < 5) {
            throw new IllegalArgumentException("BSON 文档截断: length=" + bytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes).order(java.nio.ByteOrder.LITTLE_ENDIAN);
        int total = buf.getInt();
        if (total != bytes.length) {
            throw new IllegalArgumentException("BSON 文档长度不匹配: declared=" + total + ", actual=" + bytes.length);
        }
        decodeElements(buf, out, total - 4);
        return out;
    }

    private static void decodeElements(ByteBuffer buf, JsonObject out, int limit) {
        int end = buf.position() + limit - 1; // 尾部 0x00 终止符之前
        while (buf.position() < end) {
            byte type = buf.get();
            String key = readCString(buf);
            switch (type) {
                case TYPE_DOUBLE -> out.put(key, buf.getDouble());
                case TYPE_STRING -> out.put(key, readString(buf));
                case TYPE_DOCUMENT -> out.put(key, readDocument(buf));
                case TYPE_ARRAY -> out.put(key, readArray(buf));
                case TYPE_BOOLEAN -> out.put(key, buf.get() != 0);
                case TYPE_NULL -> out.putNull(key);
                case TYPE_INT32 -> out.put(key, buf.getInt());
                case TYPE_INT64 -> out.put(key, buf.getLong());
                default -> throw new IllegalArgumentException("未知 BSON 类型: 0x"
                        + Integer.toHexString(type & 0xFF) + ", key=" + key);
            }
        }
        buf.get(); // 消费尾部 0x00 终止符
    }

    private static JsonObject readDocument(ByteBuffer buf) {
        int len = buf.getInt();
        JsonObject doc = new JsonObject();
        decodeElements(buf, doc, len - 4);
        return doc;
    }

    private static JsonArray readArray(ByteBuffer buf) {
        int len = buf.getInt();
        JsonArray arr = new JsonArray();
        int end = buf.position() + len - 4 - 1;
        while (buf.position() < end) {
            byte type = buf.get();
            readCString(buf); // 数组下标 key，丢弃
            switch (type) {
                case TYPE_DOUBLE -> arr.add(buf.getDouble());
                case TYPE_STRING -> arr.add(readString(buf));
                case TYPE_DOCUMENT -> arr.add(readDocument(buf));
                case TYPE_ARRAY -> arr.add(readArray(buf));
                case TYPE_BOOLEAN -> arr.add(buf.get() != 0);
                case TYPE_NULL -> arr.addNull();
                case TYPE_INT32 -> arr.add(buf.getInt());
                case TYPE_INT64 -> arr.add(buf.getLong());
                default -> throw new IllegalArgumentException("未知 BSON 数组元素类型: 0x"
                        + Integer.toHexString(type & 0xFF));
            }
        }
        buf.get(); // 消费尾部 0x00 终止符
        return arr;
    }

    private static String readCString(ByteBuffer buf) {
        int start = buf.position();
        while (buf.get() != 0x00) {
            // 扫描到 NUL
        }
        int len = buf.position() - start - 1;
        byte[] bytes = new byte[len];
        buf.position(start);
        buf.get(bytes);
        buf.get(); // 跳过 NUL
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static String readString(ByteBuffer buf) {
        int len = buf.getInt();
        byte[] bytes = new byte[len - 1];
        buf.get(bytes);
        buf.get(); // NUL 终止符
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
