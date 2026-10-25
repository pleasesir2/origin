package org.playmore.suspension.agent;

import lombok.Getter;
import org.objectweb.asm.*;

import java.lang.instrument.ClassFileTransformer;
import java.security.ProtectionDomain;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * {@code java.lang.VirtualThread} 挂起路径插桩器（FR-001/FR-002）。
 * <p>
 * <b>插桩目标（已在 Temurin 25.0.3+9 上逐一核实字节码，不得凭假设修改）：</b>
 * <ul>
 *   <li>{@code park()V} — 入口压入 PARK，所有 return/athrow 前弹出</li>
 *   <li>{@code parkNanos(J)V} — 入口压入 TIMED_PARK，所有 return/athrow 前弹出</li>
 *   <li>{@code sleepNanos(J)V} — 入口压入 SLEEP，所有 return/athrow 前弹出</li>
 *   <li>{@code yieldContinuation()Z} — 在 {@code invokestatic Continuation.yield}
 *       之后插入 {@code dup + SuspensionHook.onYieldResume(Z)V}</li>
 *   <li>{@code parkOnCarrierThread(ZJ)V} — 入口调用 {@code SuspensionHook.onCarrierBlock()V}</li>
 * </ul>
 * <p>
 * <b>字节码安全性设计：</b>所有插入序列都满足
 * <ul>
 *   <li>栈效果为零（栈平衡）——不新增局部变量、不新增分支；</li>
 *   <li>原方法 StackMapTable 因此保持有效，无需 COMPUTE_FRAMES 重算帧
 *       （避免插桩过程中加载 JDK 内部类带来的启动期风险）；</li>
 *   <li>仅在 visitMaxs 上追加 +2 栈深余量。</li>
 * </ul>
 * <p>
 * <b>两遍式校验：</b>先做结构预扫描（目标方法齐全 + yieldContinuation 内确实存在
 * Continuation.yield 调用），通过后才执行插桩；任何不匹配都拒绝模糊插桩，
 * 上报不兼容并 fail-open（FR-002）。
 *
 * @author playmore
 */
public final class VirtualThreadTransformer implements ClassFileTransformer {

    static final String TARGET_CLASS = "java/lang/VirtualThread";
    private static final String HOOK_CLASS = "org/playmore/suspension/bootstrap/SuspensionHook";
    private static final String CONTINUATION_CLASS = "jdk/internal/vm/Continuation";
    private static final String YIELD_NAME = "yield";
    private static final String YIELD_DESC = "(Ljdk/internal/vm/ContinuationScope;)Z";

    private static final String ENTER_WAIT = "enterWait";
    private static final String ENTER_WAIT_DESC = "(I)V";
    private static final String EXIT_WAIT = "exitWait";
    private static final String EXIT_WAIT_DESC = "()V";
    private static final String ON_YIELD_RESUME = "onYieldResume";
    private static final String ON_YIELD_RESUME_DESC = "(Z)V";
    private static final String ON_CARRIER_BLOCK = "onCarrierBlock";
    private static final String ON_CARRIER_BLOCK_DESC = "()V";
    private static final String ON_AFTER_YIELD = "onAfterYield";
    private static final String ON_AFTER_YIELD_DESC = "(Ljava/lang/Thread;I)V";

    /**
     * 挂起类型位值，与 SuspendTypes 保持一致（此处重复声明以避免 Agent 触发加载）
     */
    private static final int TYPE_PARK = 1;
    private static final int TYPE_TIMED_PARK = 2;
    private static final int TYPE_SLEEP = 4;

    /**
     * 结构不匹配或插桩异常只上报一次（FR-002：一次明确告警）
     */
    private final AtomicBoolean failureReported = new AtomicBoolean();

    /**
     * 使命完成标志：目标类插桩成功（或永久失败）后置位。
     * Agent 在 retransform 返回后立即注销本转换器。
     */
    private volatile boolean missionDone;
    /**
     * -- GETTER --
     * 目标类是否已成功插桩（或确认已被本钩子插桩）。
     */
    @Getter
    private volatile boolean transformed;

    @Override
    public byte[] transform(ClassLoader loader, String className, Class<?> classBeingRedefined,
                            ProtectionDomain protectionDomain, byte[] classfileBuffer) {
        if (missionDone) {
            return null;
        }
        if (!TARGET_CLASS.equals(className) || classfileBuffer == null) {
            return null;
        }
        try {
            StructureCheck check = verifyStructure(classfileBuffer);
            if (!check.ok()) {
                reportFailure("VirtualThread 字节码结构与预期不符: " + check);
                missionDone = true;
                return null;
            }
            if (check.alreadyInstrumented) {
                transformed = true;
                missionDone = true;
                return null;
            }
            byte[] instrumented = instrument(classfileBuffer);
            transformed = true;
            missionDone = true;
            AgentLogger.info("java.lang.VirtualThread 挂起路径插桩完成"
                    + (classBeingRedefined != null ? "（retransform）" : ""));
            return instrumented;
        } catch (Throwable t) {
            reportFailure("VirtualThread 插桩失败: " + t);
            missionDone = true;
            return null;
        }
    }

    private void reportFailure(String message) {
        if (failureReported.compareAndSet(false, true)) {
            AgentLogger.warn(message + "，检测功能关闭（fail-open），业务启动不受影响");
            System.setProperty("suspension.agent.status", "incompatible");
            System.setProperty("suspension.agent.status.detail", message);
        }
    }

    // ==================== 第一遍：结构预扫描 ====================

    private StructureCheck verifyStructure(byte[] bytes) {
        StructureCheck check = new StructureCheck();
        check.alreadyInstrumented = containsHookReference(bytes);
        ClassReader reader = new ClassReader(bytes);
        reader.accept(new ClassVisitor(Opcodes.ASM9) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor,
                                             String signature, String[] exceptions) {
                switch (name) {
                    case "park" -> {
                        if ("()V".equals(descriptor)) {
                            check.park = true;
                        }
                    }
                    case "parkNanos" -> {
                        if ("(J)V".equals(descriptor)) {
                            check.parkNanos = true;
                        }
                    }
                    case "sleepNanos" -> {
                        if ("(J)V".equals(descriptor)) {
                            check.sleepNanos = true;
                        }
                    }
                    case "yieldContinuation" -> {
                        if ("()Z".equals(descriptor)) {
                            check.yieldContinuation = true;
                            return new MethodVisitor(Opcodes.ASM9) {
                                @Override
                                public void visitMethodInsn(int opcode, String owner, String name,
                                                            String descriptor, boolean isInterface) {
                                    if (opcode == Opcodes.INVOKESTATIC
                                            && CONTINUATION_CLASS.equals(owner)
                                            && YIELD_NAME.equals(name)
                                            && YIELD_DESC.equals(descriptor)) {
                                        check.continuationYieldCall = true;
                                    }
                                }
                            };
                        }
                    }
                    case "parkOnCarrierThread" -> {
                        if ("(ZJ)V".equals(descriptor)) {
                            check.parkOnCarrierThread = true;
                        }
                    }
                    case "afterYield" -> {
                        if ("()V".equals(descriptor)) {
                            check.afterYield = true;
                            return new MethodVisitor(Opcodes.ASM9) {
                                private boolean stateRead;

                                @Override
                                public void visitMethodInsn(int opcode, String owner, String name,
                                                            String descriptor, boolean isInterface) {
                                    if (opcode == Opcodes.INVOKEVIRTUAL
                                            && TARGET_CLASS.equals(owner)
                                            && "state".equals(name)
                                            && "()I".equals(descriptor)) {
                                        stateRead = true;
                                    }
                                }

                                @Override
                                public void visitVarInsn(int opcode, int varIndex) {
                                    if (stateRead && opcode == Opcodes.ISTORE && varIndex == 1) {
                                        check.afterYieldStateInLocal1 = true;
                                    }
                                }
                            };
                        }
                    }
                    default -> {
                        // 非目标方法
                    }
                }
                return null;
            }
        }, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
        return check;
    }

    /**
     * 幂等保护：常量池中已存在钩子类引用说明已被插桩（如与其他 Agent 链式叠加）。
     */
    private static boolean containsHookReference(byte[] bytes) {
        // class 文件常量池为改进 UTF-8，ASCII 子串可直接匹配
        String marker = "SuspensionHook";
        outer:
        for (int i = 0; i + marker.length() <= bytes.length; i++) {
            for (int j = 0; j < marker.length(); j++) {
                if (bytes[i + j] != (byte) marker.charAt(j)) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    private static final class StructureCheck {
        boolean park;
        boolean parkNanos;
        boolean sleepNanos;
        boolean yieldContinuation;
        boolean continuationYieldCall;
        boolean parkOnCarrierThread;
        boolean afterYield;
        boolean afterYieldStateInLocal1;
        boolean alreadyInstrumented;

        boolean ok() {
            return park && parkNanos && sleepNanos && yieldContinuation
                    && continuationYieldCall && parkOnCarrierThread && afterYield
                    && afterYieldStateInLocal1;
        }

        @Override
        public String toString() {
            return "{park=" + park + ", parkNanos=" + parkNanos + ", sleepNanos=" + sleepNanos
                    + ", yieldContinuation=" + yieldContinuation
                    + ", continuationYieldCall=" + continuationYieldCall
                    + ", parkOnCarrierThread=" + parkOnCarrierThread
                    + ", afterYield=" + afterYield
                    + ", afterYieldStateInLocal1=" + afterYieldStateInLocal1 + '}';
        }
    }

    // ==================== 第二遍：插桩 ====================

    private byte[] instrument(byte[] bytes) {
        ClassReader reader = new ClassReader(bytes);
        ClassWriter writer = new ClassWriter(reader, 0);
        InjectionCounter counter = new InjectionCounter();
        reader.accept(new ClassVisitor(Opcodes.ASM9, writer) {
            @Override
            public MethodVisitor visitMethod(int access, String name, String descriptor,
                                             String signature, String[] exceptions) {
                MethodVisitor mv = super.visitMethod(access, name, descriptor, signature, exceptions);
                switch (name) {
                    case "park" -> {
                        if ("()V".equals(descriptor)) {
                            counter.park = true;
                            return new WaitTypeAdapter(mv, TYPE_PARK);
                        }
                    }
                    case "parkNanos" -> {
                        if ("(J)V".equals(descriptor)) {
                            counter.parkNanos = true;
                            return new WaitTypeAdapter(mv, TYPE_TIMED_PARK);
                        }
                    }
                    case "sleepNanos" -> {
                        if ("(J)V".equals(descriptor)) {
                            counter.sleepNanos = true;
                            return new WaitTypeAdapter(mv, TYPE_SLEEP);
                        }
                    }
                    case "yieldContinuation" -> {
                        if ("()Z".equals(descriptor)) {
                            counter.yieldContinuation = true;
                            return new YieldResumeAdapter(mv, counter);
                        }
                    }
                    case "parkOnCarrierThread" -> {
                        if ("(ZJ)V".equals(descriptor)) {
                            counter.parkOnCarrierThread = true;
                            return new EntryHookAdapter(mv);
                        }
                    }
                    case "afterYield" -> {
                        if ("()V".equals(descriptor)) {
                            counter.afterYield = true;
                            return new AfterYieldAdapter(mv);
                        }
                    }
                    default -> {
                        // 非目标方法
                    }
                }
                return mv;
            }
        }, 0);

        if (!counter.complete()) {
            throw new IllegalStateException("插桩注入点不完整: " + counter);
        }
        return writer.toByteArray();
    }

    private static final class InjectionCounter {
        boolean park;
        boolean parkNanos;
        boolean sleepNanos;
        boolean yieldContinuation;
        boolean yieldHookInjected;
        boolean parkOnCarrierThread;
        boolean afterYield;

        boolean complete() {
            return park && parkNanos && sleepNanos && yieldContinuation
                    && yieldHookInjected && parkOnCarrierThread && afterYield;
        }

        @Override
        public String toString() {
            return "{park=" + park + ", parkNanos=" + parkNanos + ", sleepNanos=" + sleepNanos
                    + ", yieldContinuation=" + yieldContinuation
                    + ", yieldHookInjected=" + yieldHookInjected
                    + ", parkOnCarrierThread=" + parkOnCarrierThread
                    + ", afterYield=" + afterYield + '}';
        }
    }

    // ==================== 方法适配器（全部栈平衡插入） ====================

    /**
     * park/parkNanos/sleepNanos：入口压入类型，所有 return/athrow 前弹出。
     * 插入序列为栈平衡：bipush+invokestatic（净 0）、invokestatic()V（净 0）。
     */
    private static final class WaitTypeAdapter extends MethodVisitor {
        private final int typeBit;

        WaitTypeAdapter(MethodVisitor mv, int typeBit) {
            super(Opcodes.ASM9, mv);
            this.typeBit = typeBit;
        }

        @Override
        public void visitCode() {
            super.visitCode();
            pushInt(typeBit);
            super.visitMethodInsn(Opcodes.INVOKESTATIC, HOOK_CLASS, ENTER_WAIT, ENTER_WAIT_DESC, false);
        }

        @Override
        public void visitInsn(int opcode) {
            if ((opcode >= Opcodes.IRETURN && opcode <= Opcodes.RETURN) || opcode == Opcodes.ATHROW) {
                super.visitMethodInsn(Opcodes.INVOKESTATIC, HOOK_CLASS, EXIT_WAIT, EXIT_WAIT_DESC, false);
            }
            super.visitInsn(opcode);
        }

        @Override
        public void visitMaxs(int maxStack, int maxLocals) {
            super.visitMaxs(maxStack + 2, maxLocals);
        }

        private void pushInt(int value) {
            if (value >= -1 && value <= 5) {
                super.visitInsn(Opcodes.ICONST_0 + value);
            } else {
                super.visitIntInsn(Opcodes.BIPUSH, value);
            }
        }
    }

    /**
     * yieldContinuation：在 Continuation.yield 返回后提交挂起事件。
     * 插入 dup + invokestatic(Z)V，栈效果为零，不新增分支。
     */
    private static final class YieldResumeAdapter extends MethodVisitor {
        private final InjectionCounter counter;

        YieldResumeAdapter(MethodVisitor mv, InjectionCounter counter) {
            super(Opcodes.ASM9, mv);
            this.counter = counter;
        }

        @Override
        public void visitMethodInsn(int opcode, String owner, String name,
                                    String descriptor, boolean isInterface) {
            super.visitMethodInsn(opcode, owner, name, descriptor, isInterface);
            if (opcode == Opcodes.INVOKESTATIC && CONTINUATION_CLASS.equals(owner)
                    && YIELD_NAME.equals(name) && YIELD_DESC.equals(descriptor)) {
                super.visitInsn(Opcodes.DUP);
                super.visitMethodInsn(Opcodes.INVOKESTATIC, HOOK_CLASS,
                        ON_YIELD_RESUME, ON_YIELD_RESUME_DESC, false);
                counter.yieldHookInjected = true;
            }
        }

        @Override
        public void visitMaxs(int maxStack, int maxLocals) {
            super.visitMaxs(maxStack + 2, maxLocals);
        }
    }

    /**
     * parkOnCarrierThread：入口上报 pinning/carrier 阻塞。无参调用，栈效果为零。
     */
    private static final class EntryHookAdapter extends MethodVisitor {

        EntryHookAdapter(MethodVisitor mv) {
            super(Opcodes.ASM9, mv);
        }

        @Override
        public void visitCode() {
            super.visitCode();
            super.visitMethodInsn(Opcodes.INVOKESTATIC, HOOK_CLASS,
                    ON_CARRIER_BLOCK, ON_CARRIER_BLOCK_DESC, false);
        }
    }

    /**
     * afterYield：所有正常出口插入 aload_0 + iload_1 + onAfterYield(Thread,int)，
     * 传递入口保存的原始 state，栈效果为零；覆盖 monitor enter / Object.wait 的
     * VM native freeze 卸载路径。
     */
    private static final class AfterYieldAdapter extends MethodVisitor {

        AfterYieldAdapter(MethodVisitor mv) {
            super(Opcodes.ASM9, mv);
        }

        @Override
        public void visitInsn(int opcode) {
            if (opcode == Opcodes.RETURN) {
                // Temurin 25.0.3 afterYield 在所有出口的局部变量 1 均为入口读取的原始 state。
                // 直接传值可精确处理 notify/unblock 竞态，且不访问任何私有字段。
                super.visitVarInsn(Opcodes.ALOAD, 0);
                super.visitVarInsn(Opcodes.ILOAD, 1);
                super.visitMethodInsn(Opcodes.INVOKESTATIC, HOOK_CLASS,
                        ON_AFTER_YIELD, ON_AFTER_YIELD_DESC, false);
            }
            super.visitInsn(opcode);
        }

        @Override
        public void visitMaxs(int maxStack, int maxLocals) {
            super.visitMaxs(maxStack + 2, maxLocals);
        }
    }
}
