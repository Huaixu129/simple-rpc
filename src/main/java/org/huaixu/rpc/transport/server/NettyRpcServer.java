package org.huaixu.rpc.transport.server;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.timeout.IdleStateHandler;
import lombok.extern.slf4j.Slf4j;
import org.huaixu.rpc.codec.RpcFrameDecoder;
import org.huaixu.rpc.codec.RpcMessageCodec;
import org.huaixu.rpc.provider.ServiceProvider;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public class NettyRpcServer {
    private static final int READER_IDLE_SECONDS = 15;

    private final int port;
    private final ServiceProvider serviceProvider;

    public NettyRpcServer(int port, ServiceProvider serviceProvider) {
        this.port = port;
        this.serviceProvider = serviceProvider;
    }

    public void start() {
        NioEventLoopGroup bossGroup = new NioEventLoopGroup(1);
        NioEventLoopGroup workerGroup = new NioEventLoopGroup();

        // 独立业务线程池：避免耗时业务逻辑阻塞 Netty Worker EventLoop 线程
        ExecutorService bizExecutor = createBizExecutor();

        RpcMessageCodec codec = new RpcMessageCodec();
        RpcServerHandler serverHandler = new RpcServerHandler(serviceProvider, bizExecutor);

        try {
            ServerBootstrap bootstrap = new ServerBootstrap()
                    .group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    // 服务端全连接队列大小（TCP 三次握手完成等待 accept 的队列）
                    .option(ChannelOption.SO_BACKLOG, 128)
                    // 禁用 Nagle 算法，有小包立刻发，降低 RPC 延迟
                    .childOption(ChannelOption.TCP_NODELAY, true)
                    // 开启 TCP 底层保活探测
                    .childOption(ChannelOption.SO_KEEPALIVE, true)
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ch.pipeline()
                                    // 15 秒未收到客户端任何数据（含心跳），触发 READER_IDLE 关闭僵尸连接
                                    .addLast(new IdleStateHandler(READER_IDLE_SECONDS, 0, 0))
                                    // 有状态，每次必须 new
                                    .addLast(new RpcFrameDecoder())
                                    .addLast(codec)
                                    .addLast(serverHandler);
                        }
                    });

            ChannelFuture future = bootstrap.bind(port).sync();
            Channel serverChannel = future.channel();
            log.info("NettyRpcServer started on port {}", port);

            // 注册 JVM 停机钩子：收到 SIGTERM / Ctrl+C 时触发 serverChannel.close()，唤醒下方 closeFuture().sync()
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                log.info("Shutdown hook triggered, closing NettyRpcServer...");
                serverChannel.close();
            }, "rpc-shutdown-hook"));

            // 阻塞等待服务端关闭
            serverChannel.closeFuture().sync();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("NettyRpcServer interrupted", e);
        } finally {
            bossGroup.shutdownGracefully();
            workerGroup.shutdownGracefully();
            shutdownBizExecutor(bizExecutor);
            log.info("NettyRpcServer stopped");
        }
    }

    private ExecutorService createBizExecutor() {
        int threads = Runtime.getRuntime().availableProcessors() * 2;
        AtomicInteger threadIndex = new AtomicInteger(1);
        return new ThreadPoolExecutor(
                threads,
                threads,
                60L,
                TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(1024),
                r -> new Thread(r, "rpc-biz-worker-" + threadIndex.getAndIncrement()),
                new ThreadPoolExecutor.AbortPolicy()
        );
    }

    private void shutdownBizExecutor(ExecutorService executor) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
    }
}
