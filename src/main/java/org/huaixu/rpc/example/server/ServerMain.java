package org.huaixu.rpc.example.server;

import org.huaixu.rpc.example.api.HelloService;
import org.huaixu.rpc.provider.ServiceProvider;
import org.huaixu.rpc.transport.server.NettyRpcServer;

public class ServerMain {
    public static void main(String[] args) {
        ServiceProvider serviceProvider = new ServiceProvider();
        serviceProvider.register(HelloService.class, new HelloServiceImpl());

        NettyRpcServer server = new NettyRpcServer(8080, serviceProvider);
        server.start();
    }
}
