package org.playmore.common.util;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@link BsonCodec} 编解码回环测试（PR-H）。
 * <p>
 * 覆盖 JsonObject 全值域：标量（int/long/double/boolean/string/null）、
 * 嵌套 document、array、混合结构 —— 编码后解码应还原等值结构。
 *
 * @author playmore
 */
public class BsonCodecTest {

    @Test
    public void roundtrip_scalar_types() {
        JsonObject doc = new JsonObject()
                .put("intVal", 42)
                .put("longVal", 9_876_543_210L)
                .put("doubleVal", 3.14159)
                .put("boolVal", true)
                .put("strVal", "hello 世界")
                .put("nullVal", (Object) null);

        JsonObject back = BsonCodec.decode(BsonCodec.encode(doc));
        assertEquals(42, (int) back.getInteger("intVal"));
        assertEquals(9_876_543_210L, (long) back.getLong("longVal"));
        assertEquals(3.14159, back.getDouble("doubleVal"), 1e-9);
        assertEquals(Boolean.TRUE, back.getBoolean("boolVal"));
        assertEquals("hello 世界", back.getString("strVal"));
        assertTrue(back.containsKey("nullVal") && back.getValue("nullVal") == null);
    }

    @Test
    public void roundtrip_nested_document_and_array() {
        JsonObject inner = new JsonObject().put("a", 1).put("b", "x");
        JsonObject doc = new JsonObject()
                .put("nested", inner)
                .put("arr", new JsonArray().add(1).add("two").add(3.5).add(false))
                .put("deep", new JsonObject().put("l1", new JsonObject().put("l2", 99L)));

        JsonObject back = BsonCodec.decode(BsonCodec.encode(doc));
        assertEquals(inner, back.getJsonObject("nested"));
        JsonArray arr = back.getJsonArray("arr");
        assertEquals(4, arr.size());
        assertEquals(1, (int) arr.getInteger(0));
        assertEquals("two", arr.getString(1));
        assertEquals(3.5, arr.getDouble(2), 1e-9);
        assertEquals(Boolean.FALSE, arr.getBoolean(3));
        assertEquals(99L, (long) back.getJsonObject("deep").getJsonObject("l1").getLong("l2"));
    }

    @Test
    public void roundtrip_empty_and_null() {
        assertEquals(0, BsonCodec.decode(BsonCodec.encode(null)).size());
        assertEquals(0, BsonCodec.decode(BsonCodec.encode(new JsonObject())).size());
        assertEquals(new JsonObject(), BsonCodec.decode(BsonCodec.encode(new JsonObject())));
    }

    @Test
    public void roundtrip_large_document() {
        JsonObject doc = new JsonObject();
        for (int i = 0; i < 500; i++) {
            doc.put("field_" + i, i % 2 == 0 ? (Object) i : ("value_" + i));
        }
        JsonObject back = BsonCodec.decode(BsonCodec.encode(doc));
        assertEquals(doc.size(), back.size());
        assertEquals(498, (int) back.getInteger("field_498"));
        assertEquals("value_499", back.getString("field_499"));
    }

    @Test(expected = IllegalArgumentException.class)
    public void decode_truncated_should_fail_fast() {
        byte[] valid = BsonCodec.encode(new JsonObject().put("k", 1));
        byte[] truncated = new byte[3];
        System.arraycopy(valid, 0, truncated, 0, 3);
        BsonCodec.decode(truncated);
    }
}
