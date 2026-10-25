package org.playmore.api.rpc.dispatch;

import org.junit.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * {@link FrozenIntMap}：冻结 int 表的命中 / 未命中 / 非法 key 契约。
 */
public class FrozenIntMapTest {

    @Test
    public void shouldHitEveryRegisteredKey() {
        Map<Integer, String> src = new LinkedHashMap<>();
        // 覆盖协议段连续编号（同段 cmdId 探测链不应退化）
        for (int cmd = 1101; cmd <= 1120; cmd++) {
            src.put(cmd, "handler-" + cmd);
        }
        src.put(9201, "forward");
        src.put(9301, "client-closing");

        FrozenIntMap<String> map = FrozenIntMap.of(src);

        assertEquals(src.size(), map.size());
        src.forEach((cmd, name) -> assertEquals(name, map.get(cmd)));
    }

    @Test
    public void shouldReturnNullForUnknownKey() {
        FrozenIntMap<String> map = FrozenIntMap.of(Map.of(1101, "a"));
        assertNull(map.get(1102));
        assertNull("0 是空槽哨兵，查询必须返回 null", map.get(0));
    }

    @Test
    public void emptyMapShouldBeQueryable() {
        FrozenIntMap<String> map = FrozenIntMap.empty();
        assertTrue(map.isEmpty());
        assertNull(map.get(1101));
    }

    @Test
    public void shouldRejectZeroKey() {
        assertThrows(IllegalArgumentException.class, () -> FrozenIntMap.of(Map.of(0, "bad")));
    }
}
