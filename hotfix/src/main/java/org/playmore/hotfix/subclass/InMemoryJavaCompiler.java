package org.playmore.hotfix.subclass;

import org.playmore.hotfix.compile.ClassLoaderFileManager;

import javax.tools.DiagnosticCollector;
import javax.tools.FileObject;
import javax.tools.ForwardingJavaFileManager;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 进程内内存编译器（用于源码热更）。
 * <p>
 * 在<b>运行中的服务器 JVM</b> 内，用 JDK 内置 {@code javax.tools.JavaCompiler} 把“改过的原类”
 * 源码直接编译成内存字节码，无需落盘。编译使用当前进程的完整 classpath
 * （{@code java.class.path}，部署 fat jar 场景即部署 jar），因此源码引用的所有工程类/生成类都能解析。
 * <p>
 * 关键：{@code -proc:none} 关闭注解处理器，避免误触发 {@code SubscribeCodegenProcessor} 等
 * dispatcher 代码生成（热更走“子类覆写 + 内部分流”，不需要重新生成 dispatcher）。
 * <p>
 * 产物为 {@code Map<类全名, 字节码>}，主类字节码交给 {@link RecompileHotSwap#recompileFromBytes} 派生子类。
 *
 * @author playmore
 */
public final class InMemoryJavaCompiler {

    private InMemoryJavaCompiler() {
    }

    /**
     * 使用当前进程 classpath 编译源码。
     *
     * @param className  主类全限定名（如 {@code org.playmore.game.domain.logic.playerservice.role.RoleService}）
     * @param sourceCode 完整 {@code .java} 源码文本
     * @return 类全名 → 字节码（含主类及可能的嵌套类）
     */
    public static Map<String, byte[]> compile(String className, String sourceCode) {
        return compile(className, sourceCode, null);
    }

    /**
     * 使用当前进程 classpath（可追加 extraClasspath）编译源码。
     *
     * @param className      主类全限定名
     * @param sourceCode     完整 {@code .java} 源码文本
     * @param extraClasspath 追加 classpath（可为 null；多个用系统路径分隔符拼接）
     * @return 类全名 → 字节码
     */
    public static Map<String, byte[]> compile(String className, String sourceCode, String extraClasspath) {
        CompilationResult result = compileAll(Map.of(className, sourceCode), null, extraClasspath);
        if (!result.success()) {
            throw new IllegalStateException(result.diagnostics());
        }
        return result.classes();
    }

    /**
     * 多源码一次原子编译（GM 热更平台主入口）。
     * <p>
     * 互相依赖的类放进同一个 {@code CompilationTask} 一次解析完成（javac 原生能力），
     * 这正是「多文件一次原子提交」的落地。
     *
     * @param sources     fqcn → 完整 {@code .java} 源码
     * @param classLoader 编译可见性绑定的 ClassLoader（Arthas {@code mc -c} 同款）；
     *                    为 null 时使用本类 ClassLoader（fat jar 场景即 AppClassLoader）
     * @return 编译结果（成功标志 + javac 原始诊断 + 类全名 → 字节码）
     */
    public static CompilationResult compileAll(Map<String, String> sources, ClassLoader classLoader) {
        return compileAll(sources, classLoader, null);
    }

    /**
     * 编译详情结果。
     *
     * @param success     是否编译成功
     * @param diagnostics javac 原始诊断（失败时完整回传给 GM 页面）
     * @param classes     类全名 → 字节码（含主类及内部类）
     */
    public record CompilationResult(boolean success, String diagnostics, Map<String, byte[]> classes) {
    }

    static CompilationResult compileAll(Map<String, String> sources, ClassLoader classLoader, String extraClasspath) {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        if (compiler == null) {
            return new CompilationResult(false,
                    "未找到系统 javac，进程需以 JDK（而非 JRE）运行才能支持源码热更", Map.of());
        }

        DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<>();
        StandardJavaFileManager std = compiler.getStandardFileManager(diagnostics, null, StandardCharsets.UTF_8);
        // ClassLoader 感知的文件管理器：可见性 = 磁盘 classpath + ClassLoader 包资源 + 动态类叠加
        MemoryFileManager fm = new MemoryFileManager(new ClassLoaderFileManager(std, classLoader));

        List<String> options = new ArrayList<>();
        options.add("-proc:none");
        options.add("-encoding");
        options.add("UTF-8");
        options.add("-nowarn");
        String classpath = System.getProperty("java.class.path");
        if (extraClasspath != null && !extraClasspath.isBlank()) {
            classpath = classpath + File.pathSeparator + extraClasspath;
        }
        options.add("-classpath");
        options.add(classpath);

        List<JavaFileObject> units = new ArrayList<>(sources.size());
        sources.forEach((fqcn, source) -> units.add(new StringSource(fqcn, source)));

        boolean ok;
        try {
            ok = compiler.getTask(null, fm, diagnostics, options, null, units).call();
        } catch (Throwable e) {
            return new CompilationResult(false, "编译异常: " + e + "\n" + collectDiagnostics(diagnostics), Map.of());
        }

        if (!ok) {
            return new CompilationResult(false,
                    "源码编译失败: " + String.join(",", sources.keySet()) + "\n" + collectDiagnostics(diagnostics),
                    Map.of());
        }

        Map<String, byte[]> result = new LinkedHashMap<>();
        fm.outputs.forEach((name, mc) -> result.put(name, mc.bytes()));
        return new CompilationResult(true, collectDiagnostics(diagnostics), result);
    }

    private static String collectDiagnostics(DiagnosticCollector<JavaFileObject> diagnostics) {
        StringBuilder sb = new StringBuilder();
        diagnostics.getDiagnostics().forEach(d -> sb.append(d).append('\n'));
        return sb.toString();
    }

    // ==================== 内存 JavaFileObject ====================

    /** 源码（字符串）JavaFileObject */
    private static final class StringSource extends SimpleJavaFileObject {
        private final String code;

        StringSource(String className, String code) {
            super(URI.create("string:///" + className.replace('.', '/') + Kind.SOURCE.extension), Kind.SOURCE);
            this.code = code;
        }

        @Override
        public CharSequence getCharContent(boolean ignoreEncodingErrors) {
            return code;
        }
    }

    /** 编译产物（字节码）JavaFileObject，写入内存 */
    private static final class MemoryClass extends SimpleJavaFileObject {
        private final ByteArrayOutputStream bos = new ByteArrayOutputStream();

        MemoryClass(String className) {
            super(URI.create("mem:///" + className.replace('.', '/') + Kind.CLASS.extension), Kind.CLASS);
        }

        @Override
        public OutputStream openOutputStream() {
            return bos;
        }

        byte[] bytes() {
            return bos.toByteArray();
        }
    }

    /** 捕获编译输出到内存的 FileManager */
    private static final class MemoryFileManager extends ForwardingJavaFileManager<javax.tools.JavaFileManager> {
        private final Map<String, MemoryClass> outputs = new LinkedHashMap<>();

        MemoryFileManager(javax.tools.JavaFileManager fileManager) {
            super(fileManager);
        }

        @Override
        public JavaFileObject getJavaFileForOutput(Location location, String className,
                                                   JavaFileObject.Kind kind, FileObject sibling) {
            MemoryClass mc = new MemoryClass(className);
            outputs.put(className, mc);
            return mc;
        }
    }
}
