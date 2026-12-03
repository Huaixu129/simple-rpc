package org.huaixu.rpc.transport.client;

import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import lombok.extern.slf4j.Slf4j;
import org.huaixu.rpc.protocol.MessageType;
import org.huaixu.rpc.protocol.RpcMessage;
import org.huaixu.rpc.protocol.RpcResponse;

import java.io.IOException;

@Slf4j
@ChannelHandler.Sharable
public class RpcClientHandler extends SimpleChannelInboundHandler<RpcMessage> {

    private final PendingRequests pendingRequests;

    public RpcClientHandler(PendingRequests pendingRequests) {
        this.pendingRequests = pendingRequests;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RpcMessage msg) {
        MessageType type = MessageType.fromCode(msg.getMessageType());
        if (type == MessageType.PONG) {
            log.debug("Received PONG, requestId={}", msg.getRequestId());
            return;
        }
        if (type == MessageType.RESPONSE) {
            RpcResponse response = (RpcResponse) msg.getBody();
            log.debug("Received RESPONSE, requestId={}, resp={}", msg.getRequestId(), response);
            pendingRequests.complete(msg.getRequestId(), response);
        }
    }

    /**
     * 配合 IdleStateHandler 实现客户端写空闲心跳：
     * 超过设定时间未向服务端写数据时，自动发一个 PING 保活
     */
    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent event && event.state() == IdleState.WRITER_IDLE) {
            log.debug("Writer idle, sending PING to {}", ctx.channel().remoteAddress());
            ctx.writeAndFlush(RpcMessage.ping(0L));
            return;
        }
        super.userEventTriggered(ctx, evt);
    }

    /**
     * 连接断开时，立刻唤醒并失败所有仍在等待响应的请求
     */
    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        log.warn("Connection closed by remote: {}", ctx.channel().remoteAddress());
        pendingRequests.failAll(new IOException("Connection closed: " + ctx.channel().remoteAddress()));
        super.channelInactive(ctx);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Client channel error, closing channel", cause);
        ctx.close();
    }
}
