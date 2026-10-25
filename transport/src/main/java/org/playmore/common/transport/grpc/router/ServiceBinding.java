package org.playmore.common.transport.grpc.router;

/** 接口与 Provider 类型的不可变运行时绑定。 */
public record ServiceBinding(BindingKey key, ServiceSelector defaultSelector,
                             InvocationRoute defaultRoute, ServiceDirectory directory,
                             LoadBalancer loadBalancer) {
    public ServiceBinding {
        if (key == null || defaultSelector == null || defaultRoute == null
                || directory == null || loadBalancer == null) {
            throw new IllegalArgumentException("ServiceBinding 字段不能为空");
        }
        if (defaultRoute.mode() != RouteMode.ANY) {
            throw new IllegalArgumentException("ServiceBinding 默认路由必须是 ANY");
        }
    }

    public void publish(EndpointSnapshot snapshot) {
        loadBalancer.onSnapshot(snapshot);
    }
}
