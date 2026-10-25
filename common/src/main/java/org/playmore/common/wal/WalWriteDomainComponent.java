package org.playmore.common.wal;

import lombok.extern.log4j.Log4j2;
import org.playmore.common.component.AutoBind;
import org.playmore.common.component.ComponentLifecycle;

/**
 * WAL 专用写入域组件 —— {@link WalWriteDomain}（Disruptor 单写线程）的生命周期归口。
 * <p>
 * <b>为什么组件化</b>：写线程的启停原本藏在 {@code MapDbWalStore} 的构造/close 里，
 * 与 WAL 文件句柄隐式绑定；组件化后启停由 components.conf 显式装配，
 * 停服顺序由 {@code ComponentManager} 逆序保证：依赖写入域的 store 必须排在本组件
 * <b>之后</b>声明（停服时 store 先关、写线程后关，排空语义不反转）。
 * <p>
 * <b>装配关系</b>：调用方注入本组件，把 {@link #domain()}
 * 传给 {@code MapDbWalStore(Path, WalWriteDomain)}；store 关闭时不动注入的域。
 * 本组件未列入 conf（其他服务不使用 WAL）时 {@link #domain()} 为 null，
 * 调用方需回退自建；未 start 即零线程成本。
 *
 * @author playmore
 */
@Log4j2
@AutoBind
public class WalWriteDomainComponent implements ComponentLifecycle {

    /** 本组件创建的写入域（stop 时关闭；未 start 时为 null）。 */
    private WalWriteDomain domain;

    /**
     * 共享写入域（可能为 null：本组件未列入 components.conf 时调用方需回退自建）。
     */
    public WalWriteDomain domain() {
        return domain;
    }

    @Override
    public String name() {
        return "wal-write-domain";
    }

    @Override
    public void start() {
        domain = new WalWriteDomain("playmore-wal-writer").start();
        log.info("[start] ==================== {} 组件启动完成 ====================", name());
    }

    @Override
    public void stop() {
        if (domain == null) {
            return;
        }
        try {
            // 停服到达此处时，上游 store 已逆序先停并排空 WAL 写入，
            // 优雅关闭等待环内残留任务全部消费完成
            domain.close();
        } catch (Exception e) {
            log.error("[stop] WAL 写入域关闭失败: {}", e.getMessage(), e);
        }
        domain = null;
        log.info("[stop] ==================== {} 组件停止完成 ====================", name());
    }
}
