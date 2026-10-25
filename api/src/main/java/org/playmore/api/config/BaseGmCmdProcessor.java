package org.playmore.api.config;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;


import lombok.Getter;
import org.playmore.api.annotation.GmCmd;
import org.playmore.api.domain.gm.GmRelation;
import org.playmore.api.exception.GameError;
import org.playmore.api.exception.GameException;
import org.playmore.api.verticle.BaseVerticle;
import org.playmore.api.verticle.eventbus.ExternalEventConsumer;
import org.playmore.api.verticle.eventbus.event.Address;
import org.playmore.common.util.CheckNull;

import java.lang.reflect.Method;
import java.util.*;

/**
 * GM 命令处理器基类（已移除 Spring 依赖，使用纯 Java 反射替代 Spring 工具类）
 *
 * @author zhangpeng
 */
public abstract class BaseGmCmdProcessor {

    private static final Logger log = LogManager.getLogger(BaseGmCmdProcessor.class);

    protected List<String> errors = null;
    @Getter
    protected final Map<String, GmRelation> relationMap = new HashMap<>();


    public GmRelation checkAndGetGmRelation(String cmd) {
        GmRelation relation = relationMap.get(cmd);
        if (relation == null) {
            throw new GameException(GameError.PARAM_ERROR, ", cmd: ", cmd, " not found");
        }
        return relation;
    }

    public void checkErrors() throws Exception {
        if (CheckNull.nonEmpty(errors)) {
            throw new Exception(String.format("存在重复的GM命令, %s", errors));
        }
    }

    protected void process(Object bean) {
        // 跳过代理类和 Lambda 类
        Class<?> beanClass = bean.getClass();
        if (beanClass.getName().contains("$$") || beanClass.getName().contains("$$Lambda")) {
            return;
        }
    
        Method[] methods = beanClass.getDeclaredMethods();
        for (Method method : methods) {
            GmCmd gmCmd = method.getAnnotation(GmCmd.class);
            if (gmCmd == null) {
                continue;
            }
    
            Address[] addresses = gmCmd.external().subscribe().gmEvent();
            if (CheckNull.isEmpty(addresses)) {
                log.error(String.format("GmCmd=%s, GM事件地址为空", gmCmd.desc()));
                continue;
            }
    
            Arrays.stream(addresses).forEach(address -> {
                String ads = address.toString().toLowerCase(Locale.ROOT);
                if (relationMap.containsKey(ads)) {
                    Class<?> declaringClass = method.getDeclaringClass();
                    if (declaringClass.isAssignableFrom(beanClass) || beanClass.isAssignableFrom(declaringClass)) {
                        return;
                    }
                    log.error(String.format("GM命令=%s已存在,%s", ads, relationMap.get(ads)));
                    if (errors == null) {
                        errors = new ArrayList<>();
                    }
                    errors.add(ads);
                } else {
                    // 使用 MethodHandle 版本 Consumer（替代旧的 MethodAccess transferConsumer）
                    ExternalEventConsumer consumer = ExternalEventConsumer.forMethod(
                            bean, beanClass, method.getName(),
                            Object.class, addresses, gmCmd.external().subscribe());
                    GmRelation gmRelation = createGmRelation(gmCmd.external().verticle(), consumer);
                    relationMap.put(ads, gmRelation);
                }
            });
        }
    }

    /**
     * 创建gm-relation
     *
     * @param consumer 消费逻辑
     * @return gm命令关系
     */
    protected abstract GmRelation createGmRelation(Class<? extends BaseVerticle> clazz, ExternalEventConsumer consumer);
}
