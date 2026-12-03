package org.huaixu.rpc.transport.server;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import lombok.extern.slf4j.Slf4j;
import org.huaixu.rpc.codec.RpcFrameDecoder;
import org.huaixu.rpc.codec.RpcMessageCodec;
import org.huaixu.rpc.provider.ServiceProvider;

@Slf4j
public class NettyRpcServer {
    private final int port;
    private final ServiceProvider serviceProvider;

    public NettyRpcServer(int port, ServiceProvider serviceProvider) {
        this.port = port;
        this.serviceProvider = serviceProvider;
    }

    public void start() {
        NioEventLoopGroup bossGroup = new NioEventLoopGroup(1);
        NioEventLoopGroup workerGroup = new NioEventLoopGroup();

        RpcMessageCodec codec = new RpcMessageCodec();
        RpcServerHandler serverHandler = new RpcServerHandler(serviceProvider);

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
                        protected void initChannel(SocketChannel ch) throws Exception {
                            ch.pipeline()
                                    // 有状态，每次必须 new
                                    .addLast(new RpcFrameDecoder())
                                    .addLast(codec)
                                    .addLast(serverHandler);
                        }
                    });
            ChannelFuture future = bootstrap.bind(port).sync();
            log.info("NettyRpcServer started on port {}", port);
            // 阻塞等待服务端关闭
            future.channel().closeFuture().sync();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("NettyRpcServer interrupted", e);
        } finally {
            bossGroup.shutdownGracefully();
            workerGroup.shutdownGracefully();
            log.info("NettyRpcServer stopped");
        }
    }
}
