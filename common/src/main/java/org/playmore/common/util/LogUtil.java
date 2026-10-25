package org.playmore.common.util;

import com.google.protobuf.GeneratedMessage;
import com.google.protobuf.MessageOrBuilder;
import com.google.protobuf.TextFormat;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

/**
 * 日志工具类（精简版）
 * <p>
 * 仅保留调用栈解析和 Protobuf 短格式打印等工具方法。
 * 所有日志输出已迁移至 Log4j2 原生 API（通过 @Log4j2 或 LogManager.getLogger）。
 *
 * @Author: zhangpeng
 * @Date: 2025/03/03/18:52
 */
public class LogUtil {

    private static final Logger log = LogManager.getLogger(LogUtil.class);

    public static final String DOLLAR = "$";

    /**
     * 将协议日志打印成短格式的日志
     *
     * @param obj 对象
     * @return 短格式字符串
     */
    public static Object obj2ShortStr(Object obj) {
        if (!FileUtil.isWindows() && (obj instanceof GeneratedMessage)) {
            return TextFormat.shortDebugString((MessageOrBuilder) obj);
        }
        return obj;
    }

    /**
     * 获取简单类名（去掉包名前缀）
     *
     * @param fileName 全限定类名
     * @return 简单类名
     */
    public static String getSimpleClassName(String fileName) {
        if (fileName == null) {
            return "null";
        }
        int index = fileName.lastIndexOf(".");
        if (index > 0 && ++index < fileName.length()) {
            return fileName.substring(index);
        }
        return fileName;
    }

    /**
     * 获取当前线程的调用栈信息，用于定位代码执行路径。
     * 该方法主要为了获取调用者的信息，通过遍历栈轨迹元素，找到合适的栈帧作为调用者信息返回。
     * 特别地，忽略了初始化方法和内部类方法，以获得更准确的调用者信息。
     *
     * @return 当前线程的调用栈信息字符串，如果栈信息为空，则返回空字符串。
     */
    public static String getReq(Class<?> clazz) {
        try {
            // 获取当前线程的栈轨迹元素数组
            StackTraceElement[] steArr = Thread.currentThread().getStackTrace();
            // 检查栈轨迹元素数组是否为空
            if (CheckNull.isEmpty(steArr)) {
                return StringUtils.EMPTY;
            }
            // 初始化遍历的起始位置
            int length = 4;
            // 遍历栈轨迹元素数组，寻找合适的调用者信息
            while (length < steArr.length) {
                StackTraceElement ele = steArr[length++];
                // 如果当前元素为空，跳过
                if (ele == null) {
                    continue;
                }
                // 如果当前方法名包含"init"，即为初始化方法，跳过
                if (ele.getLineNumber() <= 0 || ele.getMethodName().contains("init")) {
                    continue;
                }
                String simpleClassName = getSimpleClassName(ele.getClassName());
                // 如果当前方法名包含"$"，即为内部类方法，处理并返回调用者信息
                if (ele.getMethodName().contains(DOLLAR)) {
                    String methodName = ele.getMethodName();
                    int begin = methodName.indexOf(DOLLAR);
                    int end = methodName.lastIndexOf(DOLLAR);
                    methodName = methodName.substring(begin + 1, end);
                    // 格式化并返回调用者信息
                    return simpleClassName + "." + methodName + "():" + ele.getLineNumber();
                }
                // 如果不是内部类方法，直接返回调用者信息
                return simpleClassName + "." + ele.getMethodName() + "():" + ele.getLineNumber()
                        + getWithoutDollar(clazz);
            }
        } catch (Throwable t) {
            log.error("getReq failure", t);
        }

        // 如果遍历结束后仍未找到合适的调用者信息，返回空字符串
        return StringUtils.EMPTY;
    }

    private static String getWithoutDollar(Class<?> clazz) {
        String className = clazz.getName();
        return " - " + getSimpleClassName(className);
    }
}