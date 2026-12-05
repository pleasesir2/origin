package org.playmore.api.verticle.db;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * 无序 bulkWrite 的逐条结算。没出现在错误表里只说明驱动没报错，不说明守卫命中了。
 * {@code matched} 对不上干净条数时，这些条必须逐条复核，不能直接记成已写入。
 */
public final class BulkWriteSettlement {

    public enum Decision {
        APPLIED,
        /** 守卫可能打空，调用方要回读再分类 */
        RECHECK,
        NON_RETRYABLE,
        RETRY
    }

    private BulkWriteSettlement() {
    }

    /**
     * @param matched 成功匹配的文档数；驱动没给出时传负数，干净条全部复核
     */
    public static List<Decision> decide(int count, Set<Integer> invalid, Set<Integer> retryable, long matched) {
        List<Decision> out = new ArrayList<>(count);
        int clean = 0;
        for (int i = 0; i < count; i++) {
            if (invalid != null && invalid.contains(i)) {
                out.add(Decision.NON_RETRYABLE);
            } else if (retryable != null && retryable.contains(i)) {
                out.add(Decision.RETRY);
            } else {
                out.add(Decision.APPLIED);
                clean++;
            }
        }
        if (matched != clean) {
            for (int i = 0; i < count; i++) {
                if (out.get(i) == Decision.APPLIED) {
                    out.set(i, Decision.RECHECK);
                }
            }
        }
        return out;
    }
}
