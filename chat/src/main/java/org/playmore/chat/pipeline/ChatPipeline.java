package org.playmore.chat.pipeline;

import com.google.inject.Inject;
import com.google.inject.Singleton;
import io.vertx.core.Future;
import org.playmore.common.util.PmFuture;
import lombok.extern.log4j.Log4j2;
import org.playmore.chat.channel.ChannelKey;
import org.playmore.common.transport.proto.ChatSenderContext;

import java.util.List;

/**
 * 发言守卫管线（doc/refactor/44 §7.1 —— pipeline）。
 * <p>
 * 编排：内存守卫（content / sensitive）先跑，Redis 守卫（block / stranger）后跑，
 * 首个拒绝即短路返回。新增守卫 = 实现接口 + 插入列表（顺序即优先级）。
 * <p>
 * await 顺序编排（doc/refactor/47 §5.1）：运行在 Provider 虚拟线程执行域，
 * 顺序循环 + {@code PmFuture.await()} 替代递归 compose 链；守卫能力层保持
 * Future 契约不变（§5.2）。
 *
 * @author playmore
 */
@Log4j2
@Singleton
public class ChatPipeline {

    private final List<PublishGuard> guards;

    @Inject
    public ChatPipeline(ContentGuard content, SensitiveWordGuard sensitive,
                        BlockGuard block, StrangerGuard stranger) {
        this.guards = List.of(content, sensitive, block, stranger);
    }

    /**
     * 依次执行全部守卫（首个拒绝短路）。
     *
     * @return 全部通过的裁决；否则第一个拒绝的裁决
     */
    public Future<PublishGuard.Verdict> check(ChannelKey ck, ChatSenderContext sender,
                                              String content, int msgType) {
        try {
            return Future.succeededFuture(checkSequentially(ck, sender, content, msgType));
        } catch (Throwable t) {
            // 守卫 Future 失败（如 Redis 异常）向上传播，等价旧版 compose 链失败
            return Future.failedFuture(t);
        }
    }

    /** 顺序执行守卫（虚拟线程上 await 每个守卫的 Future；首个拒绝短路） */
    private PublishGuard.Verdict checkSequentially(ChannelKey ck, ChatSenderContext sender,
                                                   String content, int msgType) {
        for (PublishGuard guard : guards) {
            PublishGuard.Verdict verdict =
                    PmFuture.await(guard.check(ck, sender, content, msgType));
            if (!verdict.allowed()) {
                return verdict;
            }
        }
        return PublishGuard.Verdict.ALLOW;
    }
}
