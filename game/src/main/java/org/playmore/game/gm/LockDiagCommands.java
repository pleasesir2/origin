package org.playmore.game.gm;

import org.playmore.api.lock.LockDiag;
import org.playmore.common.component.AutoBind;

/**
 * {@code gm lock diag [topN]} 数据面（docs/refactor/53 §20.2）。
 * 不经 EventBus Actor 壳；Groovy / ops 虚拟域调用 {@link #lockDiag(int)}。
 */
@AutoBind
public final class LockDiagCommands {

    public String lockDiag(int topN) {
        return LockDiag.render(topN <= 0 ? 8 : topN);
    }
}
