package org.huaixu.rpc.example.client;

import lombok.extern.slf4j.Slf4j;
import org.huaixu.rpc.example.api.HelloService;
import org.huaixu.rpc.proxy.RpcClientProxy;
import org.huaixu.rpc.transport.client.NettyRpcClient;

import java.util.concurrent.CountDownLatch;

@Slf4j
public class ClientMain {
    public static void main(String[] args) throws InterruptedException {
        NettyRpcClient client = new NettyRpcClient("127.0.0.1", 8080);
        client.connect();

        try {
            RpcClientProxy proxyFactory = new RpcClientProxy(client);
            HelloService helloService = proxyFactory.getProxy(HelloService.class);

            System.out.println(helloService.sayHello("Netty"));
            System.out.println("10 + 20 = " + helloService.add(10, 20));

            int threadCount = 5;
            CountDownLatch latch = new CountDownLatch(threadCount);
            for (int i = 0; i < threadCount; i++) {
                int idx = 1;
                new Thread(() -> {
                    try {
                        String resp = helloService.sayHello("Thread-" + idx);
                        System.out.println(Thread.currentThread().getName() + " => " + resp);
                    } finally {
                        latch.countDown();
                    }
                }, "biz-thread-" + i).start();
            }
            latch.await();
        } finally {
            client.close();
        }
    }
}
