package org.playmore.api.verticle.eventbus.event;

/**
 * 内部归并事件 marker。
 * <p>
 * 实现该接口的枚举 = 「点对点归并」语义：发送时自动拼接所属域的归并入口地址 + 后缀，
 * 事件名写入 {@code eventAddress} header；消费侧不为每个事件注册独立 consumer，
 * 只在域归并地址上收（一个 Verticle 一个归并 consumer + {@code dispatch()} switch）。
 * <p>
 * 「选枚举 = 声明语义」：不再靠人工布尔标注，事件属于哪个 Actor 域由枚举实现的
 * {@link #internalEventAddress()} 决定。
 * <p>
 * <b>禁止</b>用 {@code VertxUtil.buildAddress(...)} 手拼 {@link InternalAddress} 事件的收发地址：
 * 归并模型下事件专用地址上没有 consumer，手拼地址发送只会得到 {@code NO_HANDLERS}。
 * 一律走 {@code VertxUtil.sendEvent / requestEvent / futureRequestEvent}（自动走归并入口）。
 *
 * @author playmore
 */
public interface InternalAddress extends Address {

    /**
     * 该事件所属域的归并入口地址（consumer 注册在此，发送时在其后拼接实例后缀）。
     *
     * @return 归并入口地址（如 {@code EventBusEntry.PLAYER_INTERNAL_EVENT}）
     */
    Address internalEventAddress();
}
