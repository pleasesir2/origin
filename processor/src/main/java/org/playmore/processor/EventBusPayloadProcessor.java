package org.playmore.processor;

import javax.annotation.processing.AbstractProcessor;
import javax.annotation.processing.RoundEnvironment;
import javax.annotation.processing.SupportedSourceVersion;
import javax.lang.model.SourceVersion;
import javax.lang.model.element.*;
import javax.lang.model.type.DeclaredType;
import javax.lang.model.type.TypeKind;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.Types;
import javax.tools.Diagnostic;
import java.util.List;
import java.util.Set;

/**
 * 【已退役（doc/50 §4.3），不再注册 SPI】
 * <p>
 * 历史上的 EventBus 消息体（payload）编译期类型安全检查器。已退役原因：
 * <ul>
 *   <li>与 {@link SubscribeCodegenProcessor} 对同一组注解重复校验，且白名单规则已经漂移
 *       （本类允许 enum、不认 JsonObject/JsonArray/Future 外壳，与 AGENTS.md §1.3 不一致）；</li>
 *   <li>同一违规会被两个处理器各报一次错；白名单双写必然再次漂移。</li>
 * </ul>
 * 载荷校验的唯一权威入口是 {@link SubscribeCodegenProcessor#validatePayloadTypes}，
 * 其 {@code PAYLOAD_WHITELIST} 即唯一真相源。本类保留仅供历史参考，
 * <b>不得</b>重新加回 {@code @AutoService(Processor.class)} 注册。
 * <p>
 * 由于 EventBus 消息在不同 Verticle 线程间传递，为保证线程安全，
 * {@code @Subscribe} 和 {@code @ExternalSubscribe} 方法的参数类型必须是不可变的。
 *
 * @author zhangpeng
 */
@SupportedSourceVersion(SourceVersion.RELEASE_25)
public class EventBusPayloadProcessor extends AbstractProcessor {

    private static final String SUBSCRIBE_ANNOTATION =
            "org.playmore.api.annotation.Subscribe";
    private static final String EXTERNAL_SUBSCRIBE_ANNOTATION =
            "org.playmore.api.annotation.ExternalSubscribe";

    /**
     * Protobuf Message 基类的全限定名（用于 isSubtype 检查）
     */
    private static final String PROTOBUF_MESSAGE_LITE = "com.google.protobuf.MessageLite";

    /**
     * 允许的不可变类型白名单（精确匹配全限定名）
     */
    private static final List<String> ALLOWED_TYPES = List.of(
            // 基本类型包装类
            "java.lang.Boolean",
            "java.lang.Byte",
            "java.lang.Short",
            "java.lang.Character",
            "java.lang.Integer",
            "java.lang.Long",
            "java.lang.Float",
            "java.lang.Double",
            // String
            "java.lang.String",
            // RPC 命令信封（不可变 record：int + int + 不可变 proto RpcRequest，字段全不可变，安全）
            "org.playmore.api.rpc.RpcCmdEnvelope"
    );

    @Override
    public Set<String> getSupportedAnnotationTypes() {
        return Set.of(SUBSCRIBE_ANNOTATION, EXTERNAL_SUBSCRIBE_ANNOTATION);
    }

    @Override
    public boolean process(Set<? extends TypeElement> annotations, RoundEnvironment roundEnv) {
        for (TypeElement annotation : annotations) {
            for (Element element : roundEnv.getElementsAnnotatedWith(annotation)) {
                if (element.getKind() != ElementKind.METHOD) {
                    continue;
                }
                checkMethodParameters((ExecutableElement) element);
            }
        }
        // 不消费注解，允许其他处理器继续处理
        return false;
    }

    /**
     * 检查方法的所有参数类型是否为线程安全的不可变类型
     */
    private void checkMethodParameters(ExecutableElement method) {
        List<? extends VariableElement> parameters = method.getParameters();
        // 无参方法，无需检查
        if (parameters.isEmpty()) {
            return;
        }

        for (VariableElement param : parameters) {
            TypeMirror paramType = param.asType();

            if (!isAllowedType(paramType)) {
                reportError(method, param, paramType);
            }
        }
    }

    /**
     * 判断参数类型是否为允许的线程安全类型。
     * <p>
     * 检查顺序：
     * <ol>
     *   <li>基本类型（boolean, int, long 等）→ 允许</li>
     *   <li>白名单精确匹配（包装类、String）→ 允许</li>
     *   <li>枚举类型 → 允许</li>
     *   <li>Protobuf MessageLite 子类 → 允许</li>
     *   <li>其他（含 Object、record）→ 拒绝</li>
     * </ol>
     */
    private boolean isAllowedType(TypeMirror typeMirror) {
        // 1. 基本类型（boolean, byte, short, char, int, long, float, double）
        if (typeMirror.getKind().isPrimitive()) {
            return true;
        }

        // 非声明类型（数组等）→ 拒绝
        if (typeMirror.getKind() != TypeKind.DECLARED) {
            return false;
        }

        DeclaredType declaredType = (DeclaredType) typeMirror;
        Element typeElement = declaredType.asElement();

        if (!(typeElement instanceof TypeElement te)) {
            return false;
        }

        String qualifiedName = te.getQualifiedName().toString();

        // 2. 白名单精确匹配（包装类、String）
        for (String allowed : ALLOWED_TYPES) {
            if (qualifiedName.equals(allowed)) {
                return true;
            }
        }

        // 3. 枚举类型
        if (te.getKind() == ElementKind.ENUM) {
            return true;
        }

        // 4. Protobuf MessageLite 子类（所有 Protobuf 生成类都实现 MessageLite）
        if (isProtobufMessage(typeMirror)) {
            return true;
        }

        // 5. 其他类型（含 Object、record）→ 拒绝
        // record 虽然引用不可变，但字段如果是可变类型（如 List、Map）仍不安全
        return false;
    }

    /**
     * 判断类型是否为 Protobuf MessageLite 的子类型。
     * <p>
     * 使用 {@link Types#isSubtype} 进行继承链检查，
     * 这样无论是 GeneratedMessage、GeneratedMessageV3 还是自定义的 Message 实现，
     * 都能正确识别。
     */
    private boolean isProtobufMessage(TypeMirror typeMirror) {
        TypeElement messageLiteElement = processingEnv.getElementUtils()
                .getTypeElement(PROTOBUF_MESSAGE_LITE);
        if (messageLiteElement == null) {
            // classpath 中没有 Protobuf 依赖，跳过检查
            return false;
        }
        TypeMirror messageLiteType = messageLiteElement.asType();
        Types typeUtils = processingEnv.getTypeUtils();
        // 擦除泛型后比较
        return typeUtils.isSubtype(
                typeUtils.erasure(typeMirror),
                typeUtils.erasure(messageLiteType)
        );
    }

    /**
     * 输出编译错误信息
     */
    private void reportError(ExecutableElement method, VariableElement param, TypeMirror paramType) {
        Element enclosingClass = method.getEnclosingElement();
        String className = enclosingClass instanceof TypeElement te
                ? te.getQualifiedName().toString()
                : enclosingClass.toString();

        processingEnv.getMessager().printMessage(
                Diagnostic.Kind.ERROR,
                String.format(
                        "[EventBus Payload 安全检查] 方法 '%s.%s' 的参数 '%s'（类型: %s）不是线程安全的不可变类型。"
                                + "EventBus 消息在不同 Verticle 线程间传递，为保证线程安全，"
                                + "参数类型只允许：基本类型、基本类型包装类、String、枚举、Protobuf Message。"
                                + "请修改参数类型，或将数据封装为 Protobuf 消息。",
                        className,
                        method.getSimpleName(),
                        param.getSimpleName(),
                        paramType
                ),
                param
        );
    }
}
