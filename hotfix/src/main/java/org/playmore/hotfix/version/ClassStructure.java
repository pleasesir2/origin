package org.playmore.hotfix.version;

import javassist.bytecode.AccessFlag;
import javassist.bytecode.ClassFile;
import javassist.bytecode.FieldInfo;
import javassist.bytecode.MethodInfo;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * 类结构兼容性预检：判断补丁字节码相对 jar 原始字节码是否<b>只改了方法体</b>。
 * <p>
 * JVMTI {@code RedefineClasses}/{@code RetransformClasses} 只允许改方法体、常量池与属性，
 * <b>不允许</b>增删方法/字段、改方法签名、改修饰符、改继承关系。本类在真正调用
 * retransform 之前用纯字节码比对提前给出结论，替代「先试错、再从异常 message 里
 * 猜关键字」的脆弱做法（那种做法既会漏判，也会把无关异常误判成结构变更，
 * 从而触发不可撤销的子类降级）。
 * <p>
 * 特别提示两个极易踩中的「隐式结构变更」：
 * <ul>
 *   <li><b>新增 lambda</b>：{@code list.forEach(x -> ...)} 会编译出一个新的
 *       {@code lambda$xxx$0} 合成方法，属于「新增方法」，retransform 必然失败</li>
 *   <li><b>新增匿名/内部类</b>：会产生 jar 中不存在的 {@code Foo$1}，
 *       ClassFileTransformer 无法凭空定义新类（由 apply 侧的基线缺失校验拦截）</li>
 * </ul>
 *
 * @author playmore
 */
public final class ClassStructure {

    /**
     * 类修饰符比对掩码：屏蔽 {@code ACC_SUPER}、{@code ACC_SYNTHETIC} 等
     * 与 javac 版本相关、对 redefine 合法性无意义的位，避免误判。
     */
    private static final int CLASS_FLAG_MASK = AccessFlag.PUBLIC | AccessFlag.FINAL
            | AccessFlag.INTERFACE | AccessFlag.ABSTRACT | AccessFlag.ANNOTATION | AccessFlag.ENUM;

    /**
     * 成员修饰符比对掩码：JVMTI 明确禁止变更的那些位。
     */
    private static final int MEMBER_FLAG_MASK = AccessFlag.PUBLIC | AccessFlag.PRIVATE | AccessFlag.PROTECTED
            | AccessFlag.STATIC | AccessFlag.FINAL | AccessFlag.SYNCHRONIZED | AccessFlag.NATIVE
            | AccessFlag.ABSTRACT | AccessFlag.VOLATILE | AccessFlag.TRANSIENT;

    /**
     * 单条原因里最多列举多少个差异成员，避免日志/页面被刷爆。
     */
    private static final int MAX_SAMPLE = 5;

    private ClassStructure() {
    }

    /**
     * 判断补丁字节码能否用 retransform 生效。
     *
     * @param originalBytes jar 中的原始字节码（{@link ClassFingerprint#readOriginal}）
     * @param patchedBytes  补丁编译产物字节码
     * @return {@code null} 表示结构兼容、可以 retransform；否则返回人类可读的不兼容原因
     */
    public static String incompatibleReason(byte[] originalBytes, byte[] patchedBytes) {
        ClassFile oldCf;
        ClassFile newCf;
        try {
            oldCf = parse(originalBytes);
            newCf = parse(patchedBytes);
        } catch (Exception e) {
            // 解析失败时保守地认为「无法预判」，交给 retransform 自己去试
            return null;
        }

        List<String> reasons = new ArrayList<>();

        if ((oldCf.getAccessFlags() & CLASS_FLAG_MASK) != (newCf.getAccessFlags() & CLASS_FLAG_MASK)) {
            reasons.add("类修饰符变更");
        }
        if (!eq(oldCf.getSuperclass(), newCf.getSuperclass())) {
            reasons.add("父类变更: " + oldCf.getSuperclass() + " -> " + newCf.getSuperclass());
        }
        Set<String> oldItf = new TreeSet<>(Arrays.asList(oldCf.getInterfaces()));
        Set<String> newItf = new TreeSet<>(Arrays.asList(newCf.getInterfaces()));
        if (!oldItf.equals(newItf)) {
            reasons.add("实现接口变更: " + oldItf + " -> " + newItf);
        }

        diffMembers(reasons, "方法", methods(oldCf), methods(newCf));
        diffMembers(reasons, "字段", fields(oldCf), fields(newCf));

        return reasons.isEmpty() ? null : String.join("；", reasons);
    }

    /**
     * 比对成员集合，把「新增/删除/修饰符变更」三类差异写入 reasons。
     *
     * @param kind 成员种类名（用于文案）
     * @param old  原始成员：签名 -> 修饰符
     * @param neo  补丁成员：签名 -> 修饰符
     */
    private static void diffMembers(List<String> reasons, String kind,
                                    Map<String, Integer> old, Map<String, Integer> neo) {
        List<String> added = new ArrayList<>();
        List<String> removed = new ArrayList<>();
        List<String> modifierChanged = new ArrayList<>();
        for (Map.Entry<String, Integer> e : neo.entrySet()) {
            Integer oldFlag = old.get(e.getKey());
            if (oldFlag == null) {
                added.add(e.getKey());
            } else if ((oldFlag & MEMBER_FLAG_MASK) != (e.getValue() & MEMBER_FLAG_MASK)) {
                modifierChanged.add(e.getKey());
            }
        }
        for (String sig : old.keySet()) {
            if (!neo.containsKey(sig)) {
                removed.add(sig);
            }
        }
        if (!added.isEmpty()) {
            String reason = "新增" + kind + sample(added);
            reasons.add(reason);
        }
        if (!removed.isEmpty()) {
            reasons.add("删除" + kind + sample(removed));
        }
        if (!modifierChanged.isEmpty()) {
            reasons.add(kind + "修饰符变更" + sample(modifierChanged));
        }
    }

    /**
     * 方法签名 -> 修饰符。签名含描述符，因此重载与返回值变更都能区分。
     */
    private static Map<String, Integer> methods(ClassFile cf) {
        Map<String, Integer> map = new LinkedHashMap<>();
        for (MethodInfo mi : cf.getMethods()) {
            map.put(mi.getName() + mi.getDescriptor(), mi.getAccessFlags());
        }
        return map;
    }

    /**
     * 字段签名 -> 修饰符。
     */
    private static Map<String, Integer> fields(ClassFile cf) {
        Map<String, Integer> map = new LinkedHashMap<>();
        for (FieldInfo fi : cf.getFields()) {
            map.put(fi.getName() + ":" + fi.getDescriptor(), fi.getAccessFlags());
        }
        return map;
    }

    private static ClassFile parse(byte[] bytes) throws Exception {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            return new ClassFile(in);
        }
    }

    private static boolean eq(String a, String b) {
        return a == null ? b == null : a.equals(b);
    }

    private static String sample(List<String> items) {
        if (items.size() <= MAX_SAMPLE) {
            return items.toString();
        }
        return items.subList(0, MAX_SAMPLE) + "等 " + items.size() + " 项";
    }
}
