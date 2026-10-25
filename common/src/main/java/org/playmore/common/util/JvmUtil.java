package org.playmore.common.util;

import cn.hutool.core.util.RuntimeUtil; /**
 * @ClassName JvmUtil
 * @Description: 类描述
 * @Author: Administrator
 * @CreateDate: 2026/8/1 00:21
 * @UpdateUser: 更新人
 * @UpdateDate: 2026/8/1 00:21
 * @UpdateRemark: 更新的信息
 * @Version: 1.0
 */
public class JvmUtil {

    public static final int CPU_NUM = RuntimeUtil.getProcessorCount();

}
