package org.huaixu.rpc.transport.client;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import lombok.extern.slf4j.Slf4j;
import org.huaixu.rpc.codec.RpcFrameDecoder;
import org.huaixu.rpc.codec.RpcMessageCodec;
import org.huaixu.rpc.protocol.RpcMessage;
import org.huaixu.rpc.protocol.RpcRequest;
import org.huaixu.rpc.protocol.RpcResponse;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
public class NettyRpcClient {
    private final String host;
    private final int port;
    private final AtomicLong idGenerator = new AtomicLong(0);
    private final PendingRequests pendingRequests = new PendingRequests();

    private EventLoopGroup group;
    private Channel channel;

    public NettyRpcClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void connect() {
        group = new NioEventLoopGroup();
        RpcMessageCodec codec = new RpcMessageCodec();
        RpcClientHandler clientHandler = new RpcClientHandler(pendingRequests);

        Bootstrap bootstrap = new Bootstrap()
                .group(group)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline()
                                .addLast(new RpcFrameDecoder())
                                .addLast(codec)
                                .addLast(clientHandler);
                    }
                });
        try {
            this.channel = bootstrap.connect(host, port).sync().channel();
            log.info("NettyRpcClient connected to {}:{}", host, port);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Failed to connect to " + host + ":" + port, e);
        }
    }

    public RpcResponse sendRequest(RpcRequest request) {
        if (channel == null || !channel.isActive()) {
            throw new IllegalStateException("Client is not connected");
        }

        long requestId = idGenerator.incrementAndGet();
        CompletableFuture<RpcResponse> future = new CompletableFuture<>();
        pendingRequests.put(requestId, future);

        RpcMessage message = RpcMessage.request(requestId, request);
        channel.writeAndFlush(message).addListener((ChannelFutureListener) f -> {
            if (!f.isSuccess()) {
                pendingRequests.completeExceptionally(requestId, f.cause());
            }
        });

        try {
            return future.get(5, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            pendingRequests.remove(requestId); // 超时必须清理，防止内存泄漏
            throw new RuntimeException("RPC call timeout, requestId=" + requestId, e);
        } catch (Exception e) {
            pendingRequests.remove(requestId);
            throw new RuntimeException("RPC call failed, requestId=" + requestId, e);
        }
    }

    public void close() {
        if (channel != null) {
            channel.close();
        }
        if (group != null) {
            group.shutdownGracefully();
        }
        log.info("NettyRpcClient closed");
    }
}
