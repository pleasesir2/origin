package org.playmore.hotfix.compile;

import org.playmore.hotfix.agent.HotfixTransformerRegistry;

import javax.tools.FileObject;
import javax.tools.ForwardingJavaFileManager;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.StandardLocation;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.JarURLConnection;
import java.net.URI;
import java.net.URL;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

/**
 * ClassLoader 感知的 javac 文件管理器（Arthas {@code mc} 同款原理）。
 * <p>
 * 解决 {@code -classpath java.class.path} 方案的根本缺陷：运行期动态生成的类
 * （上次热更的补丁字节码、Javassist 派生的 {@code $$$SUBCLASS}）不在磁盘 classpath 上，
 * 导致「同一个类连续热更两次、第二次引用第一次新增的成员」编译失败。
 * <p>
 * 三层类可见性（均作用于 {@link StandardLocation#CLASS_PATH} 的 {@link #list}）：
 * <ol>
 *   <li>委托标准文件管理器（磁盘 classpath，fat jar 部署下即部署 jar）</li>
 *   <li>枚举传入 {@link ClassLoader} 对目标包的资源可见性（含运行期 ClassLoader 链路）</li>
 *   <li>叠加 {@link HotfixTransformerRegistry} 中已生效补丁字节码与动态派生类</li>
 * </ol>
 * <p>
 * <b>包资源索引缓存</b>：首次枚举 fat jar 内某包的资源需扫 jar 目录，较慢；
 * 结果按「包名 → JavaFileObject 列表」全局缓存（jar 内容在进程生命周期内不变，缓存安全），
 * 后续编译直接命中缓存。
 *
 * @author playmore
 */
public final class ClassLoaderFileManager extends ForwardingJavaFileManager<StandardJavaFileManager> {

    /** 全局包资源索引缓存：包名 → 该包内的 class 资源（jar 内容运行期不变） */
    private static final ConcurrentMap<String, List<JavaFileObject>> PACKAGE_CACHE = new ConcurrentHashMap<>();

    /** 全局 JarFile 句柄缓存：jar 路径 → 常驻打开的 JarFile（避免每次编译重复打开） */
    private static final ConcurrentMap<String, JarFile> JAR_CACHE = new ConcurrentHashMap<>();

    private final ClassLoader classLoader;

    public ClassLoaderFileManager(StandardJavaFileManager delegate, ClassLoader classLoader) {
        super(delegate);
        this.classLoader = classLoader != null ? classLoader : ClassLoaderFileManager.class.getClassLoader();
    }

    @Override
    public Iterable<JavaFileObject> list(Location location, String packageName,
                                         java.util.Set<JavaFileObject.Kind> kinds, boolean recurse) throws IOException {
        Iterable<JavaFileObject> standard = super.list(location, packageName, kinds, recurse);
        if (location != StandardLocation.CLASS_PATH) {
            return standard;
        }

        List<JavaFileObject> merged = new ArrayList<>();
        standard.forEach(merged::add);

        // ClassLoader 包资源（缓存）
        if (wantsClasses(kinds)) {
            merged.addAll(PACKAGE_CACHE.computeIfAbsent(packageName, this::scanPackage));
            // 运行期动态类叠加（已生效补丁 + $$$SUBCLASS 等），不缓存——每次编译读最新
            String prefix = packageName.isEmpty() ? "" : packageName + ".";
            for (Map.Entry<String, byte[]> e : HotfixTransformerRegistry.dynamicClassOverlay().entrySet()) {
                String fqcn = e.getKey();
                if (fqcn.startsWith(prefix) && fqcn.indexOf('.', prefix.length()) < 0) {
                    merged.add(new BytesClassFile(fqcn, e.getValue()));
                }
            }
        }
        return merged;
    }

    @Override
    public String inferBinaryName(Location location, JavaFileObject file) {
        if (file instanceof BytesClassObject bin) {
            return bin.binaryName();
        }
        return super.inferBinaryName(location, file);
    }

    private static boolean wantsClasses(java.util.Set<JavaFileObject.Kind> kinds) {
        return kinds.contains(JavaFileObject.Kind.CLASS);
    }

    // ======================== 包资源扫描 ========================

    /**
     * 枚举 ClassLoader 对指定包可见的 .class 资源（仅直接子项，不递归子包）。
     * 支持 {@code file:} 目录（开发环境 classes 目录）与 {@code jar:}（fat jar 部署）两种来源。
     */
    private List<JavaFileObject> scanPackage(String packageName) {
        List<JavaFileObject> result = new ArrayList<>();
        String path = packageName.isEmpty() ? "" : packageName.replace('.', '/');
        try {
            Enumeration<URL> urls = classLoader.getResources(path);
            while (urls.hasMoreElements()) {
                URL url = urls.nextElement();
                if ("file".equals(url.getProtocol())) {
                    scanDir(new File(url.toURI()), packageName, result);
                } else if ("jar".equals(url.getProtocol())) {
                    scanJar(url, path, result);
                }
            }
        } catch (Exception e) {
            // 资源枚举失败不致命：回退到仅标准文件管理器的可见性
        }
        return List.copyOf(result);
    }

    private void scanDir(File dir, String packageName, List<JavaFileObject> out) {
        File[] files = dir.listFiles((d, name) -> name.endsWith(".class"));
        if (files == null) {
            return;
        }
        for (File f : files) {
            String simple = f.getName().substring(0, f.getName().length() - ".class".length());
            String fqcn = packageName.isEmpty() ? simple : packageName + "." + simple;
            out.add(new FileClassObject(fqcn, f));
        }
    }

    private void scanJar(URL packageUrl, String packagePath, List<JavaFileObject> out) {
        try {
            JarURLConnection conn = (JarURLConnection) packageUrl.openConnection();
            String jarPath = conn.getJarFile().getName();
            JarFile jar = JAR_CACHE.computeIfAbsent(jarPath, p -> {
                try {
                    return new JarFile(p);
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            });
            String prefix = packagePath.isEmpty() ? "" : packagePath + "/";
            Enumeration<JarEntry> entries = jar.entries();
            while (entries.hasMoreElements()) {
                JarEntry entry = entries.nextElement();
                String name = entry.getName();
                if (entry.isDirectory() || !name.startsWith(prefix) || !name.endsWith(".class")) {
                    continue;
                }
                // 仅直接子项（不递归子包），与 javac 的包列表语义一致
                String rest = name.substring(prefix.length());
                if (rest.indexOf('/') >= 0) {
                    continue;
                }
                String fqcn = name.substring(0, name.length() - ".class".length()).replace('/', '.');
                out.add(new JarClassObject(fqcn, jar, name));
            }
        } catch (Exception e) {
            // 单个 jar 枚举失败忽略
        }
    }

    // ======================== JavaFileObject 实现 ========================

    /** 携带二进制名的 class 文件对象基类 */
    private abstract static class BytesClassObject extends SimpleJavaFileObject {
        private final String fqcn;

        BytesClassObject(String fqcn, URI uri) {
            super(uri, Kind.CLASS);
            this.fqcn = fqcn;
        }

        String binaryName() {
            return fqcn;
        }
    }

    /** 内存字节码 class 对象（动态类叠加） */
    private static final class BytesClassFile extends BytesClassObject {
        private final byte[] bytes;

        BytesClassFile(String fqcn, byte[] bytes) {
            super(fqcn, URI.create("mem:///" + fqcn.replace('.', '/') + Kind.CLASS.extension));
            this.bytes = bytes;
        }

        @Override
        public InputStream openInputStream() {
            return new ByteArrayInputStream(bytes);
        }
    }

    /** 文件系统 class 对象 */
    private static final class FileClassObject extends BytesClassObject {
        private final File file;

        FileClassObject(String fqcn, File file) {
            super(fqcn, file.toURI());
            this.file = file;
        }

        @Override
        public InputStream openInputStream() throws IOException {
            return new ByteArrayInputStream(Files.readAllBytes(file.toPath()));
        }
    }

    /** jar 内 class 对象（读全部字节到内存，避免持有 entry 流） */
    private static final class JarClassObject extends BytesClassObject {
        private final JarFile jar;
        private final String entryName;

        JarClassObject(String fqcn, JarFile jar, String entryName) {
            super(fqcn, URI.create("jar:mem:///" + fqcn.replace('.', '/') + Kind.CLASS.extension));
            this.jar = jar;
            this.entryName = entryName;
        }

        @Override
        public InputStream openInputStream() throws IOException {
            JarEntry entry = jar.getJarEntry(entryName);
            try (InputStream in = jar.getInputStream(entry)) {
                return new ByteArrayInputStream(in.readAllBytes());
            }
        }
    }
}
