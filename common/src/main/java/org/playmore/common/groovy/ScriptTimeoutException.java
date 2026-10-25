package org.playmore.common.groovy;

/**
 * Groovy 脚本执行超时（疑似死循环）被强制中止时抛出。
 * <p>
 * 由 {@link ScriptExecutionGuard#checkpoint()} 抛出，沿脚本调用栈向上传播，
 * 从而中断脚本中的死循环。继承 {@link RuntimeException} 以便穿过
 * 未声明 checked 异常的脚本方法签名。
 * <p>
 * <b>注意</b>：脚本若用 {@code try { ... } catch (Throwable t) {}} 吞掉该异常，
 * 仍可继续死循环。因此沙箱（{@link GroovySandboxConfig}）需同时限制脚本的
 * 异常捕获能力，或依赖上层 WORKER 超时兜底。
 *
 * @author playmore
 */
public class ScriptTimeoutException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public ScriptTimeoutException(String message) {
        super(message);
    }

    public ScriptTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
