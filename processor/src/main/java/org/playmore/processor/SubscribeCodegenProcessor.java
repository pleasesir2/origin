package org.playmore.processor;

import com.google.auto.service.AutoService;

import javax.annotation.processing.*;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.*;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.Elements;
import javax.lang.model.util.Types;
import javax.tools.Diagnostic;
import javax.tools.JavaFileObject;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.*;

/**
 * @Subscribe / @ExternalSubscribe 编译期代码生成处理器。
 * <p>
 * 在编译期收集 @Subscribe 和 @ExternalSubscribe 注解信息，生成统一的 {@code $$SubscribeDispatcher}，
 * 包含 switch dispatch（@Subscribe + @ExternalSubscribe 统一分发）
 * + registerBroadcast（广播事件注册）
 * + registerExternal（Service 字段初始化 + consumer 注册）
 * + internalEventAddress（本 Verticle 内部归并入口）
 * + handledAddresses（本 Verticle 处理的全部事件地址）。
 * <p>
 * <b>归并 / 广播分流</b>：由事件枚举实现的 marker 类型决定——
 * 实现 {@code BroadcastAddress} 的枚举走 {@code registerBroadcast()}；否则走 {@code dispatch()} switch。
 *
 * @author playmore
 */
@AutoService(Processor.class)
@SupportedSourceVersion(SourceVersion.RELEASE_25)
public class SubscribeCodegenProcessor extends AbstractProcessor {

    private static final String SUBSCRIBE_FQN = "org.playmore.api.annotation.Subscribe";
    private static final String EXTERNAL_SUBSCRIBE_FQN = "org.playmore.api.annotation.ExternalSubscribe";
    private static final String INTERNAL_ADDRESS_FQN = "org.playmore.api.verticle.eventbus.event.InternalAddress";
    private static final String BROADCAST_ADDRESS_FQN = "org.playmore.api.verticle.eventbus.event.BroadcastAddress";

    // ==================== EventBus 载荷类型白名单（编译期硬约束，详见 docs §议题二） ====================

    /**
     * 允许的载荷类型 FQCN（除基础类型/包装类外的显式名单）。
     * <p>
     * record 唯一豁免：{@code org.playmore.api.rpc.RpcCmdEnvelope}（客户端协议分发热路径信封）。
     * 新增豁免必须改本处理器源码（形成天然阻力，杜绝万能特权通道）。
     */
    private static final Set<String> PAYLOAD_WHITELIST = Set.of(
            "java.lang.String",
            "java.lang.Boolean", "java.lang.Byte", "java.lang.Short", "java.lang.Integer",
            "java.lang.Long", "java.lang.Float", "java.lang.Double", "java.lang.Character",
            "io.vertx.core.json.JsonObject", "io.vertx.core.json.JsonArray",
            "org.playmore.api.rpc.RpcCmdEnvelope");

    /** protobuf 消息接口（白名单：MessageLite 及其子类） */
    private static final String PROTO_MESSAGE_LITE_FQN = "com.google.protobuf.MessageLite";

    /**
     * Vert.x Future：一律<b>禁止</b>作为方法返回值（doc/54 §5.6 同步订阅契约）。
     * <p>
     * 返回未完成 Future 的异步回包会破坏 EventBus consumer 逐条串行（drain 循环
     * 在 handler 返回后立即投递下一条），且绕过 {@code CoroutineLockTaskBoundary}
     * 任务边界（泄漏 Hold 无法兜底）。需要异步逻辑时：虚拟线程模型用
     * {@code PmFuture.await()}，EVENT_LOOP 模型用 {@code lockWriteAsync + compose}。
     * 用 {@code Types#erasure + Types#isAssignable} 判定，覆盖裸 Future、
     * {@code Future<T>} 与 Future 实现类。
     */
    private static final String VERTX_FUTURE_FQN = "io.vertx.core.Future";

    /** @Subscribe 收集到的方法信息，按所属类分组 */
    private final Map<TypeElement, List<SubscribeMethodInfo>> subscribeMethods = new LinkedHashMap<>();

    /** @ExternalSubscribe 按目标 Verticle FQN 索引（用于合并进 dispatcher） */
    private final Map<String, List<ExternalMethodInfo>> externalMethodsByVerticle = new LinkedHashMap<>();

    private Elements elementUtils;
    private Types typeUtils;

    // ==================== 数据结构 ====================

    static class AddressInfo {
        final String enumFqn;
        final String enumSimpleName;
        final String constantName;
        /** 枚举实现 BroadcastAddress → 广播语义 */
        final boolean broadcast;
        /** 枚举实现 InternalAddress → 归并语义 */
        final boolean internal;

        AddressInfo(String enumFqn, String enumSimpleName, String constantName,
                    boolean broadcast, boolean internal) {
            this.enumFqn = enumFqn;
            this.enumSimpleName = enumSimpleName;
            this.constantName = constantName;
            this.broadcast = broadcast;
            this.internal = internal;
        }
    }

    static class SubscribeMethodInfo {
        final String methodName;
        final List<AddressInfo> addresses;
        final boolean broadcast;
        final boolean isVoid;
        final String paramArg;

        SubscribeMethodInfo(String methodName, List<AddressInfo> addresses,
                            boolean broadcast, boolean isVoid, String paramArg) {
            this.methodName = methodName;
            this.addresses = addresses;
            this.broadcast = broadcast;
            this.isVoid = isVoid;
            this.paramArg = paramArg;
        }
    }

    static class ExternalMethodInfo {
        final String methodName;
        final String verticleFqn;
        final String verticleSimpleName;
        final String serviceFqn;
        final String serviceSimpleName;
        final List<AddressInfo> addresses;
        final boolean broadcast;
        final boolean isVoid;
        final String paramArg;

        ExternalMethodInfo(String methodName, String verticleFqn, String verticleSimpleName,
                           String serviceFqn, String serviceSimpleName,
                           List<AddressInfo> addresses, boolean broadcast, boolean isVoid,
                           String paramArg) {
            this.methodName = methodName;
            this.verticleFqn = verticleFqn;
            this.verticleSimpleName = verticleSimpleName;
            this.serviceFqn = serviceFqn;
            this.serviceSimpleName = serviceSimpleName;
            this.addresses = addresses;
            this.broadcast = broadcast;
            this.isVoid = isVoid;
            this.paramArg = paramArg;
        }
    }

    // ==================== 处理器入口 ====================

    @Override
    public synchronized void init(ProcessingEnvironment processingEnv) {
        super.init(processingEnv);
        this.elementUtils = processingEnv.getElementUtils();
        this.typeUtils = processingEnv.getTypeUtils();
    }

    @Override
    public Set<String> getSupportedAnnotationTypes() {
        return Set.of(SUBSCRIBE_FQN, EXTERNAL_SUBSCRIBE_FQN);
    }

    @Override
    public boolean process(Set<? extends TypeElement> annotations, RoundEnvironment roundEnv) {
        if (!roundEnv.processingOver()) {
            collectSubscribeMethods(roundEnv);
            collectExternalMethods(roundEnv);
        } else {
            try {
                generateSubscribeDispatchers();
            } catch (Exception e) {
                processingEnv.getMessager().printMessage(Diagnostic.Kind.ERROR,
                        "[SubscribeCodegen] 代码生成异常: " + e.getMessage());
            }
        }
        return false;
    }

    // ==================== marker 判定 ====================

    private boolean isAssignableToMarker(TypeElement enumType, String markerFqn) {
        TypeElement markerElem = elementUtils.getTypeElement(markerFqn);
        if (markerElem == null) {
            return false;
        }
        return typeUtils.isAssignable(enumType.asType(), markerElem.asType());
    }

    // ==================== @Subscribe 收集 ====================

    private void collectSubscribeMethods(RoundEnvironment roundEnv) {
        TypeElement annotationType = elementUtils.getTypeElement(SUBSCRIBE_FQN);
        if (annotationType == null) return;

        for (Element element : roundEnv.getElementsAnnotatedWith(annotationType)) {
            if (element.getKind() != ElementKind.METHOD) continue;
            ExecutableElement method = (ExecutableElement) element;
            TypeElement enclosingClass = (TypeElement) method.getEnclosingElement();

            // doc/54 §5.6：同步返回契约先于地址解析（空 addresses 不可跳过本检查）
            validateSynchronousReturn(method, "@Subscribe");

            AnnotationMirror mirror = findAnnotationMirror(method, SUBSCRIBE_FQN);
            if (mirror == null) continue;

            List<AddressInfo> addresses = extractAddresses(mirror);
            if (addresses.isEmpty()) continue;

            boolean broadcast = addresses.stream().anyMatch(a -> a.broadcast);
            validatePayloadTypes(method, "@Subscribe", broadcast);

            boolean isVoid = method.getReturnType().getKind() == TypeKind.VOID;
            String paramArg = getParamArg(method);

            subscribeMethods.computeIfAbsent(enclosingClass, k -> new ArrayList<>())
                    .add(new SubscribeMethodInfo(
                            method.getSimpleName().toString(), addresses, broadcast, isVoid, paramArg));
        }
    }

    // ==================== @ExternalSubscribe 收集 ====================

    private void collectExternalMethods(RoundEnvironment roundEnv) {
        TypeElement annotationType = elementUtils.getTypeElement(EXTERNAL_SUBSCRIBE_FQN);
        if (annotationType == null) return;

        for (Element element : roundEnv.getElementsAnnotatedWith(annotationType)) {
            if (element.getKind() != ElementKind.METHOD) continue;
            ExecutableElement method = (ExecutableElement) element;
            TypeElement serviceClass = (TypeElement) method.getEnclosingElement();

            AnnotationMirror esMirror = findAnnotationMirror(method, EXTERNAL_SUBSCRIBE_FQN);
            if (esMirror == null) continue;

            // 解析 verticle() 属性
            TypeMirror verticleType = getAnnotationClassValue(esMirror, "verticle");
            if (verticleType == null) continue;
            String verticleFqn = getTypeElementFqn(verticleType);
            String verticleSimpleName = getTypeElementSimpleName(verticleType);
            if (verticleFqn == null) continue;

            // 解析 subscribe() 内嵌注解
            AnnotationMirror innerSubscribe = getAnnotationAnnotationValue(esMirror, "subscribe");
            List<AddressInfo> addresses = innerSubscribe != null
                    ? extractAddresses(innerSubscribe) : Collections.emptyList();

            // doc/54 §5.6：同步返回契约先于地址解析（空 addresses 不可跳过本检查）
            validateSynchronousReturn(method, "@ExternalSubscribe");

            if (addresses.isEmpty()) continue;

            boolean broadcast = addresses.stream().anyMatch(a -> a.broadcast);
            validatePayloadTypes(method, "@ExternalSubscribe", broadcast);

            boolean isVoid = method.getReturnType().getKind() == TypeKind.VOID;
            String paramArg = getParamArg(method);

            String serviceFqn = serviceClass.getQualifiedName().toString();
            String serviceSimpleName = serviceClass.getSimpleName().toString();

            ExternalMethodInfo info = new ExternalMethodInfo(
                    method.getSimpleName().toString(), verticleFqn, verticleSimpleName,
                    serviceFqn, serviceSimpleName,
                    addresses, broadcast, isVoid, paramArg);

            // 按目标 Verticle 分组（合并进 dispatcher）
            externalMethodsByVerticle.computeIfAbsent(verticleFqn, k -> new ArrayList<>()).add(info);
        }
    }

    // ==================== 统一 Dispatcher 代码生成 ====================

    private void generateSubscribeDispatchers() throws IOException {
        // 收集所有需要 dispatcher 的 Verticle（@Subscribe 和 @ExternalSubscribe 的并集）
        Set<String> allVerticleFqns = new LinkedHashSet<>();
        for (TypeElement te : subscribeMethods.keySet()) {
            allVerticleFqns.add(te.getQualifiedName().toString());
        }
        allVerticleFqns.addAll(externalMethodsByVerticle.keySet());

        for (String verticleFqn : allVerticleFqns) {
            // 查找 @Subscribe 方法（如果有）
            TypeElement subscribeClass = null;
            List<SubscribeMethodInfo> subMethods = Collections.emptyList();
            for (Map.Entry<TypeElement, List<SubscribeMethodInfo>> e : subscribeMethods.entrySet()) {
                if (e.getKey().getQualifiedName().toString().equals(verticleFqn)) {
                    subscribeClass = e.getKey();
                    subMethods = e.getValue();
                    break;
                }
            }

            // 查找 @ExternalSubscribe 方法（如果有）
            List<ExternalMethodInfo> extMethods = externalMethodsByVerticle.getOrDefault(
                    verticleFqn, Collections.emptyList());

            // 确定 Verticle 的 TypeElement（用于生成源文件）
            TypeElement classElement = subscribeClass;
            if (classElement == null) {
                classElement = elementUtils.getTypeElement(verticleFqn);
                if (classElement == null) continue;
            }

            // 分流 dispatch vs broadcast（marker 判据）
            List<SubscribeMethodInfo> dispatchMethods = new ArrayList<>();
            List<SubscribeMethodInfo> broadcastMethods = new ArrayList<>();
            for (SubscribeMethodInfo m : subMethods) {
                if (m.broadcast) broadcastMethods.add(m);
                else dispatchMethods.add(m);
            }

            List<ExternalMethodInfo> extDispatchMethods = new ArrayList<>();
            List<ExternalMethodInfo> extBroadcastMethods = new ArrayList<>();
            for (ExternalMethodInfo m : extMethods) {
                if (m.broadcast) extBroadcastMethods.add(m);
                else extDispatchMethods.add(m);
            }

            generateDispatcherClass(classElement,
                    dispatchMethods, broadcastMethods,
                    extDispatchMethods, extBroadcastMethods);
        }
    }

    private void generateDispatcherClass(TypeElement classElement,
                                          List<SubscribeMethodInfo> dispatchMethods,
                                          List<SubscribeMethodInfo> broadcastMethods,
                                          List<ExternalMethodInfo> extDispatchMethods,
                                          List<ExternalMethodInfo> extBroadcastMethods) throws IOException {
        String pkg = getPackageName(classElement);
        String className = classElement.getSimpleName().toString();
        String fqn = pkg + "." + className + "$$SubscribeDispatcher";

        // 收集所有涉及的 Service 类（去重，保持顺序）
        List<ServiceFieldInfo> serviceFields = collectServiceFields(extDispatchMethods, extBroadcastMethods);

        // 计算本 Verticle 的内部归并入口（对所有 dispatch 内部事件的 internalEventAddress() 去重）
        InternalEntry internalEntry = resolveInternalEntry(classElement, dispatchMethods, extDispatchMethods);

        JavaFileObject file = processingEnv.getFiler().createSourceFile(fqn, classElement);
        try (PrintWriter w = new PrintWriter(file.openWriter())) {
            w.println("package " + pkg + ";");
            w.println();

            // imports
            Set<String> imports = new TreeSet<>();
            imports.add("org.playmore.api.config.AppContext");
            imports.add("org.playmore.api.lock.CoroutineLockTaskBoundary");
            imports.add("org.playmore.api.verticle.BaseVerticle");
            imports.add("org.playmore.api.verticle.eventbus.SubscribeDispatcher");
            imports.add("org.playmore.api.verticle.eventbus.event.Address");
            imports.add("org.playmore.api.verticle.manager.ExternalEventManager");
            for (SubscribeMethodInfo m : dispatchMethods) {
                for (AddressInfo addr : m.addresses) imports.add(addr.enumFqn);
            }
            for (SubscribeMethodInfo m : broadcastMethods) {
                for (AddressInfo addr : m.addresses) imports.add(addr.enumFqn);
            }
            for (ExternalMethodInfo m : extDispatchMethods) {
                for (AddressInfo addr : m.addresses) imports.add(addr.enumFqn);
                imports.add(m.serviceFqn);
            }
            for (ExternalMethodInfo m : extBroadcastMethods) {
                for (AddressInfo addr : m.addresses) imports.add(addr.enumFqn);
                imports.add(m.serviceFqn);
            }
            // 直接模式引用 EventBusEntry 常量，需添加 import
            if (internalEntry != null && "EventBusEntry".equals(internalEntry.enumSimpleName)) {
                imports.add("org.playmore.api.verticle.eventbus.event.impl.EventBusEntry");
            }
            for (String imp : imports) w.println("import " + imp + ";");
            w.println();

            w.println("/**");
            w.println(" * 编译期生成的统一分发器（@Subscribe + @ExternalSubscribe，由 SubscribeCodegenProcessor 生成）。");
            w.println(" */");
            w.println("public class " + className + "$$SubscribeDispatcher implements SubscribeDispatcher {");
            w.println();

            // static volatile Service 字段（@ExternalSubscribe 使用，Guice 单例全局共享）
            for (ServiceFieldInfo sf : serviceFields) {
                w.println("    private static volatile " + sf.simpleName + " " + sf.fieldName + ";");
            }
            if (!serviceFields.isEmpty()) w.println();

            // static Service setter（热更 replaceServiceInstance 时调用，将字段重指向热更子类实例）
            for (ServiceFieldInfo sf : serviceFields) {
                w.println("    public static void set" + sf.simpleName + "(" + sf.simpleName + " instance) {");
                w.println("        " + className + "$$SubscribeDispatcher." + sf.fieldName + " = instance;");
                w.println("    }");
                w.println();
            }

            // static Service 访问器（dispatch/broadcast 统一入口）
            // 优先返回热更 setter 写入的字段实例（热更感知）；字段为空时回退 AppContext.getBean()，
            // 不依赖 registerExternal() 的初始化时序，避免字段未初始化导致的 NPE。
            for (ServiceFieldInfo sf : serviceFields) {
                w.println("    private static " + sf.simpleName + " get" + sf.simpleName + "() {");
                w.println("        " + sf.simpleName + " __i = " + sf.fieldName + ";");
                w.println("        return __i != null ? __i : AppContext.getBean(" + sf.simpleName + ".class);");
                w.println("    }");
                w.println();
            }

            // dispatch()
            generateDispatchMethod(w, className, dispatchMethods, extDispatchMethods);

            // registerBroadcast()
            generateRegisterBroadcastMethod(w, className, broadcastMethods, extBroadcastMethods);

            // registerExternal()
            generateRegisterExternalMethod(w, className, serviceFields);

            // internalEventAddress()
            generateInternalEventAddressMethod(w, internalEntry);

            // handledAddresses()
            generateHandledAddressesMethod(w, dispatchMethods, broadcastMethods, extDispatchMethods, extBroadcastMethods);

            w.println("}");
        }

        processingEnv.getMessager().printMessage(Diagnostic.Kind.NOTE,
                "[SubscribeCodegen] 生成 SubscribeDispatcher: " + fqn
                        + " (@Subscribe:" + (dispatchMethods.size() + broadcastMethods.size())
                        + " @ExternalSubscribe:" + (extDispatchMethods.size() + extBroadcastMethods.size()) + ")");
    }

    /**
     * 内部归并入口信息（enumSimpleName + 代表常量），用于生成 internalEventAddress()。
     */
    private static class InternalEntry {
        final String enumSimpleName;
        final String constantName;

        InternalEntry(String enumSimpleName, String constantName) {
            this.enumSimpleName = enumSimpleName;
            this.constantName = constantName;
        }
    }

    /**
     * 对该 Verticle 所有 dispatch 内部事件的归并地址去重，恒为 1 个，否则编译期报错。
     * <p>
     * 通过 {@code @InternalEntry} 注解读取每个枚举的归并入口（EventBusEntry 常量名），
     * 多个枚举只要归并到同一个常量，视为合法（如 {@code PlayerEvent} + {@code TaskEvent}
     * 都指向 {@code PLAYER_INTERNAL_EVENT}）。
     * <p>
     * 若枚举未标注 {@code @InternalEntry}，编译期直接报错提示补充。
     */
    private InternalEntry resolveInternalEntry(TypeElement classElement,
                                               List<SubscribeMethodInfo> dispatchMethods,
                                               List<ExternalMethodInfo> extDispatchMethods) {
        // 收集所有涉及 InternalAddress 的枚举类型（去重），同时保留代表 AddressInfo
        Map<String, AddressInfo> internalEnumTypes = new LinkedHashMap<>();
        for (SubscribeMethodInfo m : dispatchMethods) {
            for (AddressInfo a : m.addresses) {
                if (a.internal) internalEnumTypes.putIfAbsent(a.enumFqn, a);
            }
        }
        for (ExternalMethodInfo m : extDispatchMethods) {
            for (AddressInfo a : m.addresses) {
                if (a.internal) internalEnumTypes.putIfAbsent(a.enumFqn, a);
            }
        }
        if (internalEnumTypes.isEmpty()) {
            return null;
        }

        // 解析每个枚举的归并入口 → EventBusEntry 常量名
        // key = EventBusEntry 常量名（如 PLAYER_INTERNAL_EVENT），value = 对应枚举信息
        Map<String, String> entryByConstant = new LinkedHashMap<>();
        for (Map.Entry<String, AddressInfo> e : internalEnumTypes.entrySet()) {
            String enumFqn = e.getKey();
            TypeElement enumType = elementUtils.getTypeElement(enumFqn);
            if (enumType == null) continue;
            String entryConstant = resolveEntryConstantName(enumType);
            if (entryConstant == null) {
                // @InternalEntry 缺失，编译期报错
                processingEnv.getMessager().printMessage(Diagnostic.Kind.ERROR,
                        "[SubscribeCodegen] 内部事件枚举 " + enumFqn
                                + " 未标注 @InternalEntry 注解，请添加 @InternalEntry(\"XXX\") 声明其归并入口");
                return null;
            }
            entryByConstant.putIfAbsent(entryConstant, enumFqn);
        }

        if (entryByConstant.size() > 1) {
            processingEnv.getMessager().printMessage(Diagnostic.Kind.ERROR,
                    "[SubscribeCodegen] 一个 Verticle 不得跨多个归并地址(EventBusEntry): "
                            + classElement.getQualifiedName()
                            + " -> 归并地址=" + entryByConstant.keySet()
                            + ", 涉及事件枚举=" + internalEnumTypes.keySet());
            return null;
        }

        String entryConstant = entryByConstant.keySet().iterator().next();
        return new InternalEntry("EventBusEntry", entryConstant);
    }

    /**
     * 读取枚举上的 {@code @InternalEntry} 注解 value，返回 EventBusEntry 常量名。
     * <p>
     * 未标注注解时返回 null，由调用方编译期报错。
     */
    private String resolveEntryConstantName(TypeElement enumType) {
        String internalEntryFqn = "org.playmore.api.verticle.eventbus.event.InternalEntry";
        for (AnnotationMirror am : enumType.getAnnotationMirrors()) {
            if (am.getAnnotationType().toString().equals(internalEntryFqn)) {
                for (Map.Entry<? extends ExecutableElement, ? extends AnnotationValue> entry
                        : am.getElementValues().entrySet()) {
                    if ("value".equals(entry.getKey().getSimpleName().toString())) {
                        return entry.getValue().getValue().toString();
                    }
                }
            }
        }
        return null;
    }

    /**
     * 收集所有涉及的 Service 类，生成字段信息（去重，保持顺序）。
     */
    @SafeVarargs
    private final List<ServiceFieldInfo> collectServiceFields(List<ExternalMethodInfo>... methodLists) {
        Map<String, ServiceFieldInfo> seen = new LinkedHashMap<>();
        for (List<ExternalMethodInfo> methods : methodLists) {
            for (ExternalMethodInfo m : methods) {
                seen.computeIfAbsent(m.serviceFqn, k ->
                        new ServiceFieldInfo(m.serviceFqn, m.serviceSimpleName,
                                "_" + m.serviceSimpleName + "_instance"));
            }
        }
        return new ArrayList<>(seen.values());
    }

    static class ServiceFieldInfo {
        final String fqn;
        final String simpleName;
        final String fieldName;

        ServiceFieldInfo(String fqn, String simpleName, String fieldName) {
            this.fqn = fqn;
            this.simpleName = simpleName;
            this.fieldName = fieldName;
        }
    }

    // ==================== dispatch() 生成 ====================

    private void generateDispatchMethod(PrintWriter w, String className,
                                         List<SubscribeMethodInfo> dispatchMethods,
                                         List<ExternalMethodInfo> extDispatchMethods) {
        w.println("    @Override");
        w.println("    public Object dispatch(Object self, Address address, Object payload) {");
        w.println("        return CoroutineLockTaskBoundary.call(() -> {");

        if (dispatchMethods.isEmpty() && extDispatchMethods.isEmpty()) {
            w.println("            return BaseVerticle.RouteMiss.MISSING;");
        } else {
            // 按枚举类型分组：@Subscribe 方法
            Map<String, List<SubscribeMethodInfo>> subByType = new LinkedHashMap<>();
            for (SubscribeMethodInfo m : dispatchMethods) {
                for (AddressInfo addr : m.addresses) {
                    subByType.computeIfAbsent(addr.enumFqn, k -> new ArrayList<>()).add(m);
                }
            }

            // 按枚举类型分组：@ExternalSubscribe 方法
            Map<String, List<ExternalMethodInfo>> extByType = new LinkedHashMap<>();
            for (ExternalMethodInfo m : extDispatchMethods) {
                for (AddressInfo addr : m.addresses) {
                    extByType.computeIfAbsent(addr.enumFqn, k -> new ArrayList<>()).add(m);
                }
            }

            // 合并所有枚举类型（保持顺序）
            Set<String> allEnumTypes = new LinkedHashSet<>();
            allEnumTypes.addAll(subByType.keySet());
            allEnumTypes.addAll(extByType.keySet());

            for (String enumFqn : allEnumTypes) {
                String enumSimple = enumFqn.substring(enumFqn.lastIndexOf('.') + 1);

                w.println("        if (address instanceof " + enumSimple + " event) {");
                w.println("            return switch (event) {");

                // @Subscribe cases
                Map<String, SubscribeMethodInfo> subCases = new LinkedHashMap<>();
                for (SubscribeMethodInfo m : subByType.getOrDefault(enumFqn, Collections.emptyList())) {
                    for (AddressInfo addr : m.addresses) {
                        if (addr.enumFqn.equals(enumFqn)) {
                            subCases.put(addr.constantName, m);
                        }
                    }
                }
                for (Map.Entry<String, SubscribeMethodInfo> ce : subCases.entrySet()) {
                    SubscribeMethodInfo m = ce.getValue();
                    if (m.isVoid) {
                        w.println("                case " + ce.getKey() + " -> {");
                        w.println("                    ((" + className + ") self)." + m.methodName + "(" + m.paramArg.replace("PAYLOAD", "payload") + ");");
                        // void 方法已调用即视为命中，yield null 表示「已处理、无应答值」；
                        // 若 yield MISSING 会被 BaseVerticle 误判为未路由，穿透到热更层并打假 WARN
                        w.println("                    yield null;");
                        w.println("                }");
                    } else {
                        w.println("                case " + ce.getKey() + " -> (("
                                + className + ") self)." + m.methodName + "(" + m.paramArg.replace("PAYLOAD", "payload") + ");");
                    }
                }

                // @ExternalSubscribe cases
                Map<String, ExternalMethodInfo> extCases = new LinkedHashMap<>();
                for (ExternalMethodInfo m : extByType.getOrDefault(enumFqn, Collections.emptyList())) {
                    for (AddressInfo addr : m.addresses) {
                        if (addr.enumFqn.equals(enumFqn)) {
                            extCases.put(addr.constantName, m);
                        }
                    }
                }
                for (Map.Entry<String, ExternalMethodInfo> ce : extCases.entrySet()) {
                    ExternalMethodInfo m = ce.getValue();
                    String accessor = "get" + m.serviceSimpleName + "()";
                    if (m.isVoid) {
                        w.println("                case " + ce.getKey() + " -> {");
                        w.println("                    " + accessor + "." + m.methodName + "(" + m.paramArg.replace("PAYLOAD", "payload") + ");");
                        // 同上：void 已调用即命中，yield null 而非 MISSING
                        w.println("                    yield null;");
                        w.println("                }");
                    } else {
                        w.println("                case " + ce.getKey() + " -> "
                                + accessor + "." + m.methodName + "(" + m.paramArg.replace("PAYLOAD", "payload") + ");");
                    }
                }

                w.println("                default -> BaseVerticle.RouteMiss.MISSING;");
                w.println("            };");
                w.println("        }");
            }
            w.println("            return BaseVerticle.RouteMiss.MISSING;");
        }

        w.println("        });");
        w.println("    }");
        w.println();
    }

    // ==================== registerBroadcast() 生成 ====================

    private void generateRegisterBroadcastMethod(PrintWriter w, String className,
                                                  List<SubscribeMethodInfo> broadcastMethods,
                                                  List<ExternalMethodInfo> extBroadcastMethods) {
        w.println("    @Override");
        w.println("    public void registerBroadcast(Object self) {");

        if (!broadcastMethods.isEmpty() || !extBroadcastMethods.isEmpty()) {
            w.println("        " + className + " verticle = (" + className + ") self;");

            // @Subscribe 广播
            for (SubscribeMethodInfo m : broadcastMethods) {
                for (AddressInfo addr : m.addresses) {
                    String consumerName = "broadcast_" + m.methodName;
                    String arg = m.paramArg.isEmpty() ? "" : m.paramArg.replace("PAYLOAD", "__p");
                    w.println("        verticle.register(");
                    w.println("            " + addr.enumSimpleName + "." + addr.constantName + ",");
                    w.println("            \"" + consumerName + "\",");
                    if (m.isVoid) {
                        w.println("            (java.util.function.Consumer<Object>) (__p) -> CoroutineLockTaskBoundary.run(() -> verticle." + m.methodName + "(" + arg + "))");
                    } else {
                        w.println("            (java.util.function.Function<Object, Object>) (__p) -> CoroutineLockTaskBoundary.call(() -> verticle." + m.methodName + "(" + arg + "))");
                    }
                    w.println("        );");
                }
            }

            // @ExternalSubscribe 广播
            for (ExternalMethodInfo m : extBroadcastMethods) {
                String accessor = "get" + m.serviceSimpleName + "()";
                for (AddressInfo addr : m.addresses) {
                    String consumerName = "ext_broadcast_" + m.serviceSimpleName + "_" + m.methodName;
                    String arg = m.paramArg.isEmpty() ? "" : m.paramArg.replace("PAYLOAD", "__p");
                    w.println("        verticle.register(");
                    w.println("            " + addr.enumSimpleName + "." + addr.constantName + ",");
                    w.println("            \"" + consumerName + "\",");
                    if (m.isVoid) {
                        w.println("            (java.util.function.Consumer<Object>) (__p) -> CoroutineLockTaskBoundary.run(() -> " + accessor + "." + m.methodName + "(" + arg + "))");
                    } else {
                        w.println("            (java.util.function.Function<Object, Object>) (__p) -> CoroutineLockTaskBoundary.call(() -> " + accessor + "." + m.methodName + "(" + arg + "))");
                    }
                    w.println("        );");
                }
            }
        }

        w.println("    }");
        w.println();
    }

    // ==================== registerExternal() 生成 ====================

    /**
     * 生成 registerExternal() 方法：登记 dispatcher 的 static setter（供热更 replaceServiceInstance 重指向字段）。
     * <p>
     * 编译期 {@code @ExternalSubscribe} 的分发已收敛为 dispatch()/registerBroadcast() 内 {@code get{Service}()}
     * 读取 static 字段（{@code AppContext.getBean} 兜底），不再创建 {@code ExternalEventConsumer}。
     * 本方法仅登记 setter，热更时由 {@code ExternalEventManager.replaceServiceInstance} 调用 setter 重指向字段。
     * <p>
     * 通过 {@code manager.markExternalInitialized()} 幂等，确保每个 Verticle 类只登记一次。
     */
    private void generateRegisterExternalMethod(PrintWriter w, String className,
                                                 List<ServiceFieldInfo> serviceFields) {
        w.println("    @Override");
        w.println("    public void registerExternal(Object self, ExternalEventManager manager) {");

        if (serviceFields.isEmpty()) {
            // 无 @ExternalSubscribe 的 Verticle 保持空方法
            w.println("        // 无 @ExternalSubscribe 方法，保持空实现");
        } else {
            String dispatcherClass = className + "$$SubscribeDispatcher";
            // 幂等检查：每个 Verticle 类只登记一次 setter
            w.println("        if (!manager.markExternalInitialized(((BaseVerticle) self).getClass())) {");
            w.println("            return; // 已初始化（幂等）");
            w.println("        }");
            // 登记 dispatcher static setter（热更时重指向 static 字段）
            for (ServiceFieldInfo sf : serviceFields) {
                w.println("        manager.registerDispatcherSetter(" + sf.simpleName + ".class, "
                        + dispatcherClass + ".class, \"set" + sf.simpleName + "\");");
            }
        }
        w.println("    }");
        w.println();
    }

    // ==================== internalEventAddress() 生成 ====================

    private void generateInternalEventAddressMethod(PrintWriter w, InternalEntry entry) {
        w.println("    @Override");
        w.println("    public Address internalEventAddress() {");
        if (entry == null) {
            w.println("        return null;");
        } else {
            // @InternalEntry 注解声明的 EventBusEntry 常量
            w.println("        return " + entry.enumSimpleName + "." + entry.constantName + ";");
        }
        w.println("    }");
        w.println();
    }

    // ==================== handledAddresses() 生成 ====================

    private void generateHandledAddressesMethod(PrintWriter w,
                                                List<SubscribeMethodInfo> dispatchMethods,
                                                List<SubscribeMethodInfo> broadcastMethods,
                                                List<ExternalMethodInfo> extDispatchMethods,
                                                List<ExternalMethodInfo> extBroadcastMethods) {
        // 去重（enumSimpleName.constantName）
        Map<String, AddressInfo> all = new LinkedHashMap<>();
        for (SubscribeMethodInfo m : dispatchMethods) for (AddressInfo a : m.addresses) all.putIfAbsent(a.enumSimpleName + "." + a.constantName, a);
        for (SubscribeMethodInfo m : broadcastMethods) for (AddressInfo a : m.addresses) all.putIfAbsent(a.enumSimpleName + "." + a.constantName, a);
        for (ExternalMethodInfo m : extDispatchMethods) for (AddressInfo a : m.addresses) all.putIfAbsent(a.enumSimpleName + "." + a.constantName, a);
        for (ExternalMethodInfo m : extBroadcastMethods) for (AddressInfo a : m.addresses) all.putIfAbsent(a.enumSimpleName + "." + a.constantName, a);

        w.println("    @Override");
        w.println("    public java.util.List<Address> handledAddresses() {");
        if (all.isEmpty()) {
            w.println("        return java.util.List.of();");
        } else {
            StringBuilder sb = new StringBuilder("        return java.util.List.of(");
            boolean first = true;
            for (AddressInfo a : all.values()) {
                if (!first) sb.append(", ");
                sb.append(a.enumSimpleName).append(".").append(a.constantName);
                first = false;
            }
            sb.append(");");
            w.println(sb.toString());
        }
        w.println("    }");
        w.println();
    }

    // ==================== 注解解析工具方法 ====================

    private AnnotationMirror findAnnotationMirror(Element element, String annotationFqn) {
        for (AnnotationMirror mirror : element.getAnnotationMirrors()) {
            if (mirror.getAnnotationType().toString().equals(annotationFqn)) {
                return mirror;
            }
        }
        return null;
    }

    /**
     * 从 @Subscribe 的 AnnotationMirror 中提取所有 Address 枚举值。
     * 遍历所有显式设置的事件属性，提取返回枚举数组的属性。
     */
    private List<AddressInfo> extractAddresses(AnnotationMirror subscribeMirror) {
        List<AddressInfo> addresses = new ArrayList<>();
        for (Map.Entry<? extends ExecutableElement, ? extends AnnotationValue> entry
                : subscribeMirror.getElementValues().entrySet()) {

            AnnotationValue value = entry.getValue();
            Object val = value.getValue();
            if (val instanceof List<?> list) {
                for (Object item : list) {
                    if (item instanceof AnnotationValue av) {
                        AddressInfo info = parseEnumAnnotationValue(av);
                        if (info != null && !"NONE".equals(info.constantName)) {
                            addresses.add(info);
                        }
                    }
                }
            } else {
                // 单值（不太可能，但兜底处理）
                AddressInfo info = parseEnumAnnotationValue(value);
                if (info != null && !"NONE".equals(info.constantName)) {
                    addresses.add(info);
                }
            }
        }
        return addresses;
    }

    private AddressInfo parseEnumAnnotationValue(AnnotationValue av) {
        Object val = av.getValue();
        if (val instanceof VariableElement ve) {
            TypeElement enumType = (TypeElement) ve.getEnclosingElement();
            boolean broadcast = isAssignableToMarker(enumType, BROADCAST_ADDRESS_FQN);
            boolean internal = isAssignableToMarker(enumType, INTERNAL_ADDRESS_FQN);
            return new AddressInfo(
                    enumType.getQualifiedName().toString(),
                    enumType.getSimpleName().toString(),
                    ve.getSimpleName().toString(),
                    broadcast, internal);
        }
        return null;
    }

    /**
     * 从注解的 Class 类型属性中提取 TypeMirror。
     */
    private TypeMirror getAnnotationClassValue(AnnotationMirror mirror, String attrName) {
        for (Map.Entry<? extends ExecutableElement, ? extends AnnotationValue> entry
                : mirror.getElementValues().entrySet()) {
            if (attrName.equals(entry.getKey().getSimpleName().toString())) {
                return (TypeMirror) entry.getValue().getValue();
            }
        }
        return null;
    }

    /**
     * 从注解的注解类型属性中提取 AnnotationMirror。
     */
    private AnnotationMirror getAnnotationAnnotationValue(AnnotationMirror mirror, String attrName) {
        for (Map.Entry<? extends ExecutableElement, ? extends AnnotationValue> entry
                : mirror.getElementValues().entrySet()) {
            if (attrName.equals(entry.getKey().getSimpleName().toString())) {
                return (AnnotationMirror) entry.getValue().getValue();
            }
        }
        return null;
    }

    private String getTypeElementFqn(TypeMirror typeMirror) {
        if (typeMirror instanceof DeclaredType dt) {
            Element elem = dt.asElement();
            if (elem instanceof TypeElement te) {
                return te.getQualifiedName().toString();
            }
        }
        return null;
    }

    private String getTypeElementSimpleName(TypeMirror typeMirror) {
        if (typeMirror instanceof DeclaredType dt) {
            Element elem = dt.asElement();
            if (elem instanceof TypeElement te) {
                return te.getSimpleName().toString();
            }
        }
        return null;
    }

    private String getPackageName(TypeElement typeElement) {
        return elementUtils.getPackageOf(typeElement).getQualifiedName().toString();
    }

    // ==================== 载荷白名单校验 ====================

    /**
     * 校验 @Subscribe / @ExternalSubscribe 方法的参数与返回值类型是否落在白名单内。
     * <p>
     * 白名单：Java 基础类型及包装类 / String / JsonObject / JsonArray /
     * protobuf MessageLite 子类 / void（仅返回值）/ RpcCmdEnvelope（唯一 record 豁免）。
     * 显式拒绝：Object、List/Map/Set、数组、未实现 MessageLite 的自定义类、其余 record。
     * 违规直接 {@link Diagnostic.Kind#ERROR}，编译失败。
     */
    private void validatePayloadTypes(ExecutableElement method, String annoName, boolean broadcast) {
        List<? extends VariableElement> params = method.getParameters();
        if (params.size() > 1) {
            payloadError(method, annoName, "参数个数 " + params.size() + " 超过 1 个");
            return;
        }
        if (params.size() == 1) {
            checkPayloadType(method, annoName, "参数", params.get(0).asType());
        }
        TypeMirror returnType = method.getReturnType();
        if (returnType.getKind() != TypeKind.VOID) {
            checkReturnType(method, annoName, returnType, broadcast);
        }
    }

    /**
     * 同步返回契约校验（doc/54 §5.6）：两种注解的方法一律禁止返回
     * {@code io.vertx.core.Future}（裸 / 泛型 / 实现类均拒绝）。
     * 校验时机在地址解析之前——空 addresses 的 continue 不会跳过本检查。
     */
    private void validateSynchronousReturn(ExecutableElement method, String annoName) {
        TypeMirror returnType = method.getReturnType();
        if (returnType.getKind() == TypeKind.VOID) {
            return;
        }
        TypeElement futureElem = elementUtils.getTypeElement(VERTX_FUTURE_FQN);
        if (futureElem == null) {
            return;
        }
        if (typeUtils.isAssignable(typeUtils.erasure(returnType), typeUtils.erasure(futureElem.asType()))) {
            processingEnv.getMessager().printMessage(Diagnostic.Kind.ERROR,
                    "[SubscribeCodegen] " + annoName + " 方法 "
                            + ((TypeElement) method.getEnclosingElement()).getQualifiedName() + "#" + method.getSimpleName()
                            + " 返回 " + returnType + "：禁止返回 io.vertx.core.Future（doc/54 §5.6 同步订阅契约——"
                            + "异步回包破坏 Actor 逐条串行且绕过任务边界；"
                            + "虚拟线程模型请用 PmFuture.await()，EVENT_LOOP 模型请用 lockAsync + compose）");
        }
    }

    /**
     * 返回值校验：同步契约（{@link #validateSynchronousReturn}）之后走载荷白名单。
     */
    private void checkReturnType(ExecutableElement method, String annoName,
                                 TypeMirror returnType, boolean broadcast) {
        checkPayloadType(method, annoName, "返回值", returnType);
    }

    private void checkPayloadType(ExecutableElement method, String annoName, String role, TypeMirror type) {
        // 基础类型（int/long/boolean/...）直接放行
        if (type.getKind().isPrimitive()) {
            return;
        }
        // 数组一律拒绝
        if (type.getKind() == TypeKind.ARRAY) {
            payloadError(method, annoName, role + "为数组类型 " + type + "（请改用 proto repeated 字段）");
            return;
        }
        if (type instanceof DeclaredType declaredType) {
            Element elem = declaredType.asElement();
            if (!(elem instanceof TypeElement typeElement)) {
                payloadError(method, annoName, role + "类型 " + type + " 无法解析");
                return;
            }
            String fqn = typeElement.getQualifiedName().toString();
            // 显式名单（含唯一 record 豁免 RpcCmdEnvelope）
            if (PAYLOAD_WHITELIST.contains(fqn)) {
                return;
            }
            // protobuf MessageLite 子类放行
            TypeElement messageLite = elementUtils.getTypeElement(PROTO_MESSAGE_LITE_FQN);
            if (messageLite != null && typeUtils.isAssignable(type, messageLite.asType())) {
                return;
            }
            // 其余 record 一律拒绝
            if (typeElement.getKind() == ElementKind.RECORD) {
                payloadError(method, annoName, role + "为 record 类型 " + fqn
                        + "（唯一豁免为 org.playmore.api.rpc.RpcCmdEnvelope，新增豁免需改 SubscribeCodegenProcessor 源码）");
                return;
            }
            payloadError(method, annoName, role + "类型 " + fqn + " 不在白名单内");
            return;
        }
        payloadError(method, annoName, role + "类型 " + type + " 不在白名单内");
    }

    private void payloadError(ExecutableElement method, String annoName, String detail) {
        processingEnv.getMessager().printMessage(Diagnostic.Kind.ERROR,
                "[SubscribeCodegen] " + annoName + " 方法 "
                        + ((TypeElement) method.getEnclosingElement()).getQualifiedName() + "#" + method.getSimpleName()
                        + " 违反 EventBus 载荷白名单: " + detail
                        + "。允许: Java 基础类型及包装类 / String / JsonObject / JsonArray / "
                        + "protobuf MessageLite 子类 / void(仅返回值) / "
                        + "RpcCmdEnvelope(唯一 record 豁免)；"
                        + "禁止: Object / List / Map / Set / 数组 / 其他 record 或自定义类",
                method);
    }

    /**
     * 获取方法调用时的参数表达式（用于生成的方法调用代码）。
     * <p>
     * 0 参数方法：返回空字符串（无参数）
     * 1 参数且类型为 Object：返回 "PAYLOAD"（占位符，由调用方替换为 payload/msg）
     * 1 参数且为具体类型：返回 "(String) PAYLOAD" 等带类型转换的表达式
     */
    private String getParamArg(ExecutableElement method) {
        List<? extends VariableElement> params = method.getParameters();
        if (params.isEmpty()) return "";

        TypeMirror paramType = params.get(0).asType();
        String typeName = paramType.toString();

        if ("java.lang.Object".equals(typeName) || "Object".equals(typeName)) {
            return "PAYLOAD";
        }
        return "(" + typeName + ") PAYLOAD";
    }
}
