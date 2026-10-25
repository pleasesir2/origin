package org.playmore.common.concurrent.lock;

import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

public class LongOpenTableTest {

    @Test
    public void putGetRemoveZeroKey() {
        LongOpenTable table = new LongOpenTable();
        LockEntry e = dummy(0);
        table.put(0L, e);
        assertSame(e, table.get(0L));
        assertSame(e, table.remove(0L));
        assertNull(table.get(0L));
        assertEquals(0, table.size());
    }

    @Test
    public void fuzzyAgainstHashMap() {
        LongOpenTable table = new LongOpenTable();
        Map<Long, LockEntry> expect = new HashMap<>();
        Random rnd = new Random(53);
        for (int i = 0; i < 20_000; i++) {
            long k = rnd.nextInt(4000);
            int op = rnd.nextInt(3);
            if (op == 0) {
                LockEntry e = dummy(k);
                table.put(k, e);
                expect.put(k, e);
            } else if (op == 1) {
                assertEquals(expect.get(k), table.get(k));
            } else {
                assertEquals(expect.remove(k), table.remove(k));
            }
        }
        assertEquals(expect.size(), table.size());
        expect.forEach((k, v) -> assertSame(v, table.get(k)));
    }

    private static LockEntry dummy(long id) {
        return new LockEntry(AdapterLockNamespace.RAW, id, null);
    }
}
