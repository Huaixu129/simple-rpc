package org.huaixu.rpc.proxy;

import org.huaixu.rpc.protocol.RpcRequest;
import org.huaixu.rpc.protocol.RpcResponse;
import org.huaixu.rpc.transport.client.NettyRpcClient;

import java.lang.reflect.Proxy;

public class RpcClientProxy {
    private final NettyRpcClient client;

    public RpcClientProxy(NettyRpcClient client) {
        this.client = client;
    }

    @SuppressWarnings("unchecked")
    public <T> T getProxy(Class<T> interfacesClass) {
        return (T) Proxy.newProxyInstance(
                interfacesClass.getClassLoader(),
                new Class<?>[]{interfacesClass},
                ((proxy, method, args) -> {
                    // Object 自带方法直接在本地执行，不走网络
                    if (method.getDeclaringClass() == Object.class) {
                        return method.invoke(this, args);
                    }

                    RpcRequest request = RpcRequest.builder()
                            .interfaceName(interfacesClass.getName())
                            .methodName(method.getName())
                            .paramTypes(method.getParameterTypes())
                            .args(args)
                            .build();

                    RpcResponse response = client.sendRequest(request);
                    if (response.getError() != null) {
                        throw new RuntimeException("Remote RPC error: " + response.getError());
                    }
                    return response.getData();
                })
        );
    }
}
