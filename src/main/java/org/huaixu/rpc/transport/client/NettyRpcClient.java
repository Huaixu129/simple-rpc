package org.huaixu.rpc.transport.client;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.timeout.IdleStateHandler;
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
    private static final int WRITER_IDLE_SECONDS = 5;

    private final String host;
    private final int port;
    private final AtomicLong idGenerator = new AtomicLong(0);
    private final PendingRequests pendingRequests = new PendingRequests();

    private EventLoopGroup group;
    private Bootstrap bootstrap;
    private volatile Channel channel;
    private volatile boolean closed = false;

    public NettyRpcClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void connect() {
        group = new NioEventLoopGroup();
        RpcMessageCodec codec = new RpcMessageCodec();
        RpcClientHandler clientHandler = new RpcClientHandler(pendingRequests);

        bootstrap = new Bootstrap()
                .group(group)
                .channel(NioSocketChannel.class)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000)
                .handler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline()
                                // 5 秒没有写数据，触发 WRITER_IDLE 事件发送心跳 PING（有状态，每次必须 new）
                                .addLast(new IdleStateHandler(0, WRITER_IDLE_SECONDS, 0))
                                .addLast(new RpcFrameDecoder())
                                .addLast(codec)
                                .addLast(clientHandler);
                    }
                });

        doConnect();
    }

    /**
     * 建立或重建连接（加锁防止多线程并发触发重复重连）
     */
    private synchronized void doConnect() {
        if (closed) {
            throw new IllegalStateException("Client has been closed");
        }
        if (channel != null && channel.isActive()) {
            return;
        }
        try {
            this.channel = bootstrap.connect(host, port).sync().channel();
            log.info("NettyRpcClient connected to {}:{}", host, port);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Failed to connect to " + host + ":" + port, e);
        }
    }

    /**
     * 获取可用连接：如果连接意外断开，自动触发重连
     */
    private Channel getActiveChannel() {
        if (channel == null || !channel.isActive()) {
            log.warn("Channel inactive, reconnecting to {}:{}...", host, port);
            doConnect();
        }
        return channel;
    }

    public RpcResponse sendRequest(RpcRequest request) {
        Channel activeChannel = getActiveChannel();

        long requestId = idGenerator.incrementAndGet();
        CompletableFuture<RpcResponse> future = new CompletableFuture<>();
        pendingRequests.put(requestId, future);

        RpcMessage message = RpcMessage.request(requestId, request);
        activeChannel.writeAndFlush(message).addListener((ChannelFutureListener) f -> {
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
        closed = true;
        if (channel != null) {
            channel.close();
        }
        if (group != null) {
            group.shutdownGracefully();
        }
        log.info("NettyRpcClient closed");
    }
}
