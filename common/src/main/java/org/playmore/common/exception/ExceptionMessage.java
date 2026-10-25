package org.playmore.common.exception;

import io.netty.util.internal.StringUtil;
import lombok.extern.log4j.Log4j2;
import org.apache.commons.lang3.StringUtils;
import org.playmore.common.util.TurPle;

import java.lang.reflect.Array;
import java.util.Collection;

@Log4j2
public class ExceptionMessage {
    /**
     * 抛出错误信息拼接（支持 Throwable 提取）
     *
     * @param message 错误信息
     * @return 包含消息和异常的元组
     */
    public static TurPle<String, Throwable> throwableSpliceMsg(Object... message) {
        if (null != message) {
            if (message.length == 1 && message[0] instanceof Throwable) {
                return new TurPle<>(null, (Throwable) message[0]);
            }

            StringBuilder sb = new StringBuilder();
            TurPle<String, Throwable> turPle = new TurPle<>();
            try {
                for (Object obj : message) {
                    if (obj == null) {
                        continue;
                    }
                    if (obj instanceof Throwable) {
                        turPle.setB((Throwable) obj);
                        continue;
                    }
                    appendMessage(sb, obj);
                }

                turPle.setA(sb.toString());
                return turPle;
            } catch (Throwable t) {
                log.error("", t);
            }
        }

        return null;
    }

    /**
     * 将数组中的数据拼接为一个字符串
     *
     * @param message 要拼接的消息数组
     * @return 拼接后的字符串
     */
    public static String spliceMessage(Object... message) {
        if (null != message) {
            StringBuilder sb = new StringBuilder();
            try {
                for (Object obj : message) {
                    if (obj != null) {
                        appendMessage(sb, obj);
                    }
                }
            } catch (Throwable t) {
                log.error("", t);
            }
            return sb.toString();
        }
        return StringUtil.EMPTY_STRING;
    }

    @SuppressWarnings("unchecked")
    private static void appendMessage(StringBuilder sb, Object obj) {
        if (obj.getClass().isArray()) {
            // 数组
            int len = Array.getLength(obj);
            for (int i = 0; i < len; i++) {
                appendMessage(sb, Array.get(obj, i));
            }
        } else if (obj instanceof Collection) {
            // 集合
            for (Object o : (Collection<Object>) obj) {
                appendMessage(sb, o);
            }
        } else {
            sb.append(StringUtils.SPACE).append(obj);
        }
    }
}
