package org.playmore.hotfix.subclass;

import javassist.*;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import java.io.*;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

/**
 * 子类重编译热更方案
 * <p>
 * 通过 Javassist 动态创建原类的子类，突破 Instrumentation redefine 的限制：
 * <ul>
 *   <li>可以新增字段</li>
 *   <li>可以新增方法</li>
 *   <li>可以修改方法签名</li>
 * </ul>
 * <p>
 * <b>限制</b>：
 * <ul>
 *   <li>无法覆写 static 方法（子类继承机制限制）</li>
 *   <li>无法覆写 private 方法（子类不可见）</li>
 *   <li>无法覆写 final 方法（编译器限制）</li>
 *   <li>原类构造函数不能是 private</li>
 *   <li>每次热更创建新 ClassLoader，需注意 Metaspace 泄漏</li>
 * </ul>
 *
 * @author playmore
 */
public class RecompileHotSwap {

    public static final Logger logger = LogManager.getLogger("HOTFIX");

    /** 子类后缀名 */
    public static final String SUBCLASS_SUFFIX = "$$$SUBCLASS";

    /** class dump 输出目录名（运行时产物统一收口：约定工作目录为模块目录，指向仓库根 runtime/recompile-output） */
    private static final String DUMP_DIR = "../runtime/recompile-output";

    /**
     * 基于原类创建子类并加载
     * <p>
     * 流程：
     * <ol>
     *   <li>从 class 文件读取新版本的字节码</li>
     *   <li>用 Javassist 将其改名为 原类名$$$SUBCLASS</li>
     *   <li>设置父类为原类，构造函数调用 super()</li>
     *   <li>移除 final 方法（子类无法覆写）</li>
     *   <li>移除 static 方法（子类无法覆写 static，保留会导致方法签名冲突）</li>
     *   <li>通过新 ClassLoader 加载子类</li>
     * </ol>
     *
     * @param oldClass 原类的 Class 对象
     * @return 新子类的 Class 对象
     * @throws Exception 重编译失败时抛出
     */
    public static Class<?> recompileClass(Class<?> oldClass) throws Exception {
        ClassPool pool = ClassPool.getDefault();

        // 必须在 makeClass 之前取原类 CtClass：makeClass 会以原类名缓存新 CtClass，
        // 顶掉原类的缓存条目，之后再按名查找会拿到新类自身，导致自继承
        CtClass oldCtClass = getOrInsertCtClass(pool, oldClass);

        // 从 class 文件中读取新版本的字节码
        CtClass newCtClass;
        try (InputStream classInputStream = getClassInputStream(oldClass)) {
            newCtClass = pool.makeClass(classInputStream);
        }

        return buildAndLoadSubclass(oldClass, oldCtClass, newCtClass);
    }

    /**
     * 基于“原类新版字节码”创建子类并加载（源码热更路径，字节码由内存编译得到，不落盘）
     * <p>
     * 与 {@link #recompileClass} 等价，区别仅在于新版字节码来源：此方法直接接收字节数组，
     * 供 {@link InMemoryJavaCompiler} 编译产物直接驱动子类派生。
     *
     * @param oldClass         原类的 Class 对象
     * @param newVersionBytes  原类新版本的字节码（同包同名，编译产物）
     * @return 新子类的 Class 对象
     * @throws Exception 重编译失败时抛出
     */
    public static Class<?> recompileFromBytes(Class<?> oldClass, byte[] newVersionBytes) throws Exception {
        ClassPool pool = ClassPool.getDefault();

        // 必须在 makeClass 之前取原类 CtClass：makeClass 会以原类名缓存新 CtClass，
        // 顶掉原类的缓存条目，之后再按名查找会拿到新类自身，导致自继承
        CtClass oldCtClass = getOrInsertCtClass(pool, oldClass);

        CtClass newCtClass;
        try (InputStream in = new ByteArrayInputStream(newVersionBytes)) {
            newCtClass = pool.makeClass(in);
        }

        return buildAndLoadSubclass(oldClass, oldCtClass, newCtClass);
    }

    /**
     * 公共逻辑：将“原类新版 CtClass”改造为子类并通过新 ClassLoader 加载。
     * <p>
     * <b>顺序约束</b>：oldCtClass 必须由调用方在 {@code pool.makeClass} 之前取得。
     * makeClass 会以原类名缓存新 CtClass、顶掉原类的缓存条目，若之后再按名查找，
     * 拿到的是新类自身，{@code setSuperclass} 会造成自继承（super_class == this_class），
     * defineClass 解析父类时触发 {@code ClassCircularityError}。
     *
     * @param oldClass   原类
     * @param oldCtClass 原类 CtClass（makeClass 之前取得，保证不是新类自身）
     * @param newCtClass 原类新版字节码对应的 CtClass（尚未改名）
     * @return 加载后的子类 Class
     */
    private static Class<?> buildAndLoadSubclass(Class<?> oldClass, CtClass oldCtClass, CtClass newCtClass) throws Exception {
        String newFullClassName = oldClass.getName() + SUBCLASS_SUFFIX;

        try {
            // 新类改名，设置父类为原来的类（先改名再设父类：改名只替换常量池中的旧名引用，
            // 此时父类尚未写入，不会被改写；反之父类会被 rename 波及成新类自身）
            newCtClass.replaceClassName(oldClass.getName(), newFullClassName);
            newCtClass.setSuperclass(oldCtClass);

            // 防御校验：父类绝不能是新类自身，否则生成的字节码 defineClass 时必然 ClassCircularityError
            if (newCtClass.getSuperclass() == newCtClass
                    || newFullClassName.equals(newCtClass.getSuperclass().getName())) {
                throw new IllegalStateException("子类派生异常：父类被设置为自身（" + newFullClassName
                        + "），请检查 ClassPool 缓存与 setSuperclass 顺序");
            }

            // 处理构造函数
            setupConstructor(newCtClass, oldClass);

            // 移除子类无法覆写的方法（final / static）
            removeNonOverridableMethods(newCtClass, oldClass);

            // 生成字节码
            byte[] targetBytes = newCtClass.toBytecode();

            // 登记为动态类：后续热更编译（ClassLoaderFileManager 叠加层）可见该派生类
            org.playmore.hotfix.agent.HotfixTransformerRegistry.registerDynamicClass(newFullClassName, targetBytes);

            // dump 到文件（便于调试）
            dumpClass(targetBytes, oldClass.getSimpleName() + SUBCLASS_SUFFIX);

            // 通过新 ClassLoader 加载子类
            RecompileClassLoader classLoader = new RecompileClassLoader(
                    oldClass.getClassLoader(), newFullClassName, targetBytes);
            Class<?> newClass = classLoader.findClass(newFullClassName);

            logger.info("子类重编译成功: {} → {}", oldClass.getName(), newFullClassName);
            return newClass;
        } finally {
            // 从 ClassPool 中移除临时类，以便多次热更
            newCtClass.detach();
        }
    }

    /**
     * 获取 CtClass，如果 ClassPool 中找不到则插入 ClassPath 后重试
     */
    private static CtClass getOrInsertCtClass(ClassPool pool, Class<?> clazz) throws NotFoundException {
        try {
            return pool.getCtClass(clazz.getName());
        } catch (NotFoundException e) {
            // 运行在 web 容器（如 tomcat）中的程序，可能存在多个 ClassLoader，
            // 导致 ClassPool.getDefault() 找不到对应的 class
            // 参考：https://www.javassist.org/tutorial/tutorial.html "Class search path"
            logger.warn("ClassPool 中未找到 {}，尝试插入 ClassPath", clazz.getName());
            pool.insertClassPath(new ClassClassPath(clazz));
            return pool.getCtClass(clazz.getName());
        }
    }

    /**
     * 设置子类的默认构造函数
     */
    private static void setupConstructor(CtClass newCtClass, Class<?> oldClass) throws NotFoundException, CannotCompileException {
        CtConstructor constructor;
        try {
            constructor = newCtClass.getDeclaredConstructor(new CtClass[0]);
        } catch (NotFoundException e) {
            throw new RuntimeException("原类没有默认构造函数，无法创建子类: " + oldClass.getName(), e);
        }

        int modifiers = constructor.getModifiers();
        if (Modifier.isPrivate(modifiers)) {
            throw new RuntimeException("原类构造函数是 private，无法继承: " + oldClass.getName());
        }

        // 设置子类的构造函数为 public（方便后续 newInstance）
        constructor.setModifiers(Modifier.PUBLIC);
        // 设置默认构造函数体为 super()
        constructor.setBody("super();");
    }

    /**
     * 移除子类无法覆写的方法（final 和 static）
     */
    private static void removeNonOverridableMethods(CtClass newCtClass, Class<?> oldClass) throws NotFoundException {
        CtMethod[] declaredMethods = newCtClass.getDeclaredMethods();
        for (CtMethod method : declaredMethods) {
            int modifiers = method.getModifiers();
            boolean isFinal = Modifier.isFinal(modifiers);
            boolean isStatic = Modifier.isStatic(modifiers);

            if (isFinal || isStatic) {
                String reason = isFinal ? "final" : "static";
                logger.warn("移除子类中不可覆写的方法: {}.{}() [{}]",
                        oldClass.getSimpleName(), method.getName(), reason);
                newCtClass.removeMethod(method);
            }
        }
    }

    // ======================== 文件操作 ========================

    /**
     * 获取类的 .class 文件输入流
     * <p>
     * 支持从目录和 JAR 文件中读取。
     *
     * @param clazz 目标类
     * @return class 文件输入流
     * @throws Exception 读取失败时抛出
     */
    public static InputStream getClassInputStream(Class<?> clazz) throws Exception {
        String classLocation = clazz.getProtectionDomain().getCodeSource().getLocation().getPath();
        String classRelativePath = clazz.getName().replace('.', '/') + ".class";

        if (classLocation.endsWith(".jar")) {
            // 从 JAR 文件中读取
            JarFile jarFile = new JarFile(classLocation);
            JarEntry entry = jarFile.getJarEntry(classRelativePath);
            if (entry == null) {
                jarFile.close();
                throw new FileNotFoundException("JAR 中找不到 class: " + classRelativePath);
            }
            // 注意：返回的 InputStream 在 JarFile close 后会失效，
            // 调用方使用 try-with-resources 时需要注意
            // 这里先读取全部内容到内存
            try (InputStream jarInputStream = jarFile.getInputStream(entry)) {
                byte[] bytes = readAllBytes(jarInputStream);
                jarFile.close();
                return new ByteArrayInputStream(bytes);
            }
        } else {
            // 从目录中读取
            File classFile = new File(classLocation, classRelativePath);
            if (!classFile.exists()) {
                throw new FileNotFoundException("class 文件不存在: " + classFile.getAbsolutePath());
            }
            return new FileInputStream(classFile);
        }
    }

    /**
     * 读取 InputStream 的全部内容
     */
    private static byte[] readAllBytes(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(4096);
        byte[] buffer = new byte[4096];
        int bytesRead;
        while ((bytesRead = in.read(buffer)) != -1) {
            out.write(buffer, 0, bytesRead);
        }
        return out.toByteArray();
    }

    /**
     * 将生成的子类字节码 dump 到文件（便于调试）
     *
     * @param classBytes 字节码
     * @param className  类名（不含包名）
     */
    private static void dumpClass(byte[] classBytes, String className) {
        try {
            String basePath = new File("").getAbsolutePath();
            String timestamp = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd_HH-mm-ss"));
            String fileName = className + "-" + timestamp + ".class";
            // 注意：createDirectories 的参数应该是目录路径，不是文件路径
            Path dirPath = Paths.get(basePath, DUMP_DIR);
            Files.createDirectories(dirPath);
            Path filePath = dirPath.resolve(fileName);
            Files.write(filePath, classBytes);
            logger.info("class dump: {}", filePath.toAbsolutePath());
        } catch (IOException e) {
            logger.warn("class dump 失败: {}", className, e);
        }
    }
}
