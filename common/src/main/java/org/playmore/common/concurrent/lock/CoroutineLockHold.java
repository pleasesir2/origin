package org.playmore.common.concurrent.lock;

/**
 * 持有凭证。必须 try-with-resources 使用；忘记 close 由任务边界兜底强制释放。
 */
public interface CoroutineLockHold extends AutoCloseable {

    /** 幂等；重复调用只记一次 duplicate-close 指标。 */
    @Override
    void close();

    boolean isHeld();

    CoroutineLockMode mode();

    /** 是否为重入层（非最外层）。 */
    boolean reentrant();

    /** fencing token；FencePolicy.NONE 或读锁时为 0。 */
    long fencingToken();

    /**
     * 写锁原子降级为读锁。调用后本句柄失效，返回的读句柄接管释放责任。
     */
    CoroutineLockHold downgrade();
}
