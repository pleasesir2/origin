package org.playmore.hotfix.subclass;

/**
 * 子类热更专用 ClassLoader
 * <p>
 * 每次子类重编译热更都会创建一个新的 ClassLoader 实例来加载生成的子类。
 * 当子类不再被引用时，该 ClassLoader 及其加载的 Class 可以被 GC 回收。
 * <p>
 * <b>注意</b>：频繁热更可能导致 Metaspace 增长，需关注 JVM 参数 -XX:MaxMetaspaceSize。
 *
 * @author playmore
 */
public class RecompileClassLoader extends ClassLoader {

    private final String className;
    private byte[] byteCodes;
    private Class<?> cachedClass;

    public RecompileClassLoader(ClassLoader parent, String className, byte[] byteCodes) {
        super(parent);
        this.className = className;
        this.byteCodes = byteCodes;
    }

    @Override
    public Class<?> findClass(String name) throws ClassNotFoundException {
        if (!name.equals(className)) {
            throw new ClassNotFoundException("此 ClassLoader 只负责加载: " + className + ", 请求的是: " + name);
        }

        if (cachedClass != null) {
            return cachedClass;
        }

        cachedClass = defineClass(name, byteCodes, 0, byteCodes.length);
        // 释放字节数组内存（Class 已加载到 Metaspace，字节码不再需要）
        byteCodes = null;
        return cachedClass;
    }
}
