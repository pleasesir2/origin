package org.playmore.chat.owner;

import com.google.protobuf.Message;
import org.playmore.common.transport.proto.ChatHistoryRq;
import org.playmore.common.transport.proto.ChatPublishRq;

/**
 * 已经转发过一次的请求。收到后若本节点不是主，直接拒绝，不再转出去。
 */
public final class CellHop {

    public static final String TAG = "cell-hop";

    private CellHop() {
    }

    public static boolean hopped(ChatPublishRq rq) {
        return tagged(rq);
    }

    public static boolean hopped(ChatHistoryRq rq) {
        return rq != null && rq.hasRouteMeta() && "1".equals(rq.getRouteMeta().getTagsMap().get(TAG));
    }

    private static boolean tagged(ChatPublishRq rq) {
        return rq != null && rq.hasRouteMeta() && "1".equals(rq.getRouteMeta().getTagsMap().get(TAG));
    }

    public static ChatPublishRq mark(ChatPublishRq rq) {
        return rq.toBuilder()
                .setRouteMeta(rq.hasRouteMeta()
                        ? rq.getRouteMeta().toBuilder().putTags(TAG, "1").build()
                        : org.playmore.common.transport.proto.RpcRouteMeta.newBuilder().putTags(TAG, "1").build())
                .build();
    }

    public static ChatHistoryRq mark(ChatHistoryRq rq) {
        return rq.toBuilder()
                .setRouteMeta(rq.hasRouteMeta()
                        ? rq.getRouteMeta().toBuilder().putTags(TAG, "1").build()
                        : org.playmore.common.transport.proto.RpcRouteMeta.newBuilder().putTags(TAG, "1").build())
                .build();
    }

    /** 测试与排障用。 */
    static boolean tagged(Message message) {
        return message instanceof ChatPublishRq pub && hopped(pub)
                || message instanceof ChatHistoryRq hist && hopped(hist);
    }
}
