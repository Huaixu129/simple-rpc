package org.huaixu.rpc.example.server;

import org.huaixu.rpc.example.api.HelloService;

public class HelloServiceImpl implements HelloService {
    @Override
    public String sayHello(String name) {
        return "Hello, " + name + "! (from Netty RPC Server)";
    }

    @Override
    public int add(int a, int b) {
        return a + b;
    }
}
