/**
 * game 模块 Groovy 脚本占位/示例。
 *
 * 作用：
 * 1) 保证 game/src/main/java/org/playmore/game/scripts/groovy/ 目录物理存在，
 *    使 {@code new GroovyScriptEngine(...)} 构造不会因 root 目录缺失抛 IOException。
 * 2) 提供一个可直接被 DoGroovyActor 本地模式调用的示例方法，便于联调验证。
 *
 * 调用示例（EventBus 侧 argsJson）：
 * {
 *   "groovyPath": "HelloScript.groovy",
 *   "methodName": "hello",
 *   "inputs": "world"
 * }
 */
class HelloScript {

    /**
     * 无参方法示例
     */
    String ping() {
        return "pong"
    }

    /**
     * 带参方法示例：入参为空格分隔的 String[]
     */
    String hello(String[] args) {
        if (args == null || args.length == 0) {
            return "hello, anonymous"
        }
        return "hello, " + args.join(" ")
    }

}
