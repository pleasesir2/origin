package org.playmore.chat.owner;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import org.playmore.api.exception.GameError;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.chat.store.ChatChannelStore;
import org.playmore.chat.store.ChatChannelStore.PublishOutcome;
import org.playmore.common.config.AppConfig;
import org.playmore.common.transport.proto.ChatPublishRq;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 同一个 cell 上，前一批 Lua 还在飞时把后来的发言攒进同一轮。
 * 没有在途写入时立刻发出，单条发言不额外等待。
 */
public final class ChatPublishCoalescer {

    public static final class Pending {
        public final ChannelKey ck;
        public final ChatPublishRq rq;
        public final long uid;
        public final Promise<PublishOutcome> promise = Promise.promise();

        Pending(ChannelKey ck, ChatPublishRq rq, long uid) {
            this.ck = ck;
            this.rq = rq;
            this.uid = uid;
        }
    }

    private final ChatChannelStore store;
    private final ChatCellDirectory directory;
    private final int batchMax;
    private final ConcurrentLinkedQueue<Pending>[] queues;
    private final AtomicBoolean[] flushing;

    @SuppressWarnings("unchecked")
    public ChatPublishCoalescer(ChatChannelStore store, ChatCellDirectory directory) {
        this.store = store;
        this.directory = directory;
        this.batchMax = Math.max(1, AppConfig.getInt("chat.cell.batch-max", 32));
        int cells = Math.max(1, directoryCellCount());
        this.queues = new ConcurrentLinkedQueue[cells];
        this.flushing = new AtomicBoolean[cells];
        for (int i = 0; i < cells; i++) {
            queues[i] = new ConcurrentLinkedQueue<>();
            flushing[i] = new AtomicBoolean();
        }
    }

    public Future<PublishOutcome> submit(ChannelKey ck, ChatPublishRq rq, long uid) {
        int cell = directory.cellOf(ck);
        if (cell < 0 || cell >= queues.length) {
            return Future.succeededFuture(PublishOutcome.rejected(GameError.CHAT_CHANNEL_REBUILDING));
        }
        Pending pending = new Pending(ck, rq, uid);
        queues[cell].add(pending);
        drain(cell);
        return pending.promise.future();
    }

    private void drain(int cell) {
        if (!flushing[cell].compareAndSet(false, true)) {
            return;
        }
        pump(cell);
    }

    /** 调用方已持有 flushing。排空当前队列；空了才放开，放开后若又有新元素则重新持有。 */
    private void pump(int cell) {
        List<Pending> batch = new ArrayList<>(batchMax);
        Pending next;
        while (batch.size() < batchMax && (next = queues[cell].poll()) != null) {
            batch.add(next);
        }
        if (batch.isEmpty()) {
            flushing[cell].set(false);
            if (!queues[cell].isEmpty() && flushing[cell].compareAndSet(false, true)) {
                pump(cell);
            }
            return;
        }
        Map<ChannelKey, List<Pending>> groups = new LinkedHashMap<>();
        for (Pending pending : batch) {
            groups.computeIfAbsent(pending.ck, key -> new ArrayList<>()).add(pending);
        }
        Future<Void> chain = Future.succeededFuture();
        for (Map.Entry<ChannelKey, List<Pending>> group : groups.entrySet()) {
            List<Pending> members = group.getValue();
            chain = chain.compose(ignored -> store.flushCoalesced(group.getKey(), members)
                    .recover(err -> {
                        failAll(members, err);
                        return Future.succeededFuture();
                    }));
        }
        chain.onComplete(ar -> pump(cell));
    }

    private static void failAll(List<Pending> members, Throwable err) {
        for (Pending pending : members) {
            if (!pending.promise.future().isComplete()) {
                pending.promise.fail(err);
            }
        }
    }

    private static int directoryCellCount() {
        return org.playmore.chat.channel.ChatCellConfig.enabled()
                ? org.playmore.chat.channel.ChatCellConfig.cells()
                : 1;
    }
}
