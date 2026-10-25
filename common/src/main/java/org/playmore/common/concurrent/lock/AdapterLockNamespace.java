package org.playmore.common.concurrent.lock;

/**
 * 适配层给非 {@link CoroutineLockKey} 的原始 key（如测试里的 String）用的内部域。
 */
enum AdapterLockNamespace implements LockNamespace {

    RAW;

    private final int index = LockNamespaces.nextIndex();
    private final CoroutineLockOptions options = CoroutineLockOptions.DEFAULT;

    @Override
    public String id() {
        return "ADAPTER_RAW";
    }

    @Override
    public int index() {
        return index;
    }

    @Override
    public CoroutineLockOptions defaultOptions() {
        return options;
    }
}
