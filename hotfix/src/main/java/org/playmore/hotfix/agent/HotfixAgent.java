package org.playmore.hotfix.agent;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.instrument.Instrumentation;

/**
 * 热更新 Java Agent 入口
 * <p>
 * 支持两种加载方式：
 * <ul>
 *   <li>premain：JVM 启动时通过 -javaagent 参数加载</li>
 *   <li>agentmain：运行时通过 Attach API 动态加载</li>
 * </ul>
 * <p>
 * 本类只负责持有 {@link Instrumentation}；补丁的编译与生效统一由 GM 平台经
 * {@code RpcHotfixService} → {@code HotfixActor} → {@code HotfixEngine} 推送触发。
 *
 * @author playmore
 */
public class HotfixAgent {

    private static final Logger logger = LogManager.getLogger("HOTFIX");

    public static Instrumentation inst;

    public static void agentmain(String agentArgs, Instrumentation inst) throws Exception {
        init(agentArgs, inst);
    }

    public static void premain(String agentArgs, Instrumentation inst) throws Exception {
        init(agentArgs, inst);
    }

    public static void init(String agentArgs, Instrumentation inst) throws Exception {
        HotfixAgent.inst = inst;
        logger.info("\n=============================HotfixAgent start==============================");
        logger.info("HotfixAgent loaded classes count: {}", inst.getAllLoadedClasses().length);
        logger.info("HotfixAgent classloader: {}", HotfixAgent.class.getClassLoader());
        logger.info("HotfixAgent isRedefineClassesSupported: {}", inst.isRedefineClassesSupported());
        logger.info("HotfixAgent isRetransformClassesSupported: {}", inst.isRetransformClassesSupported());
    }
}
