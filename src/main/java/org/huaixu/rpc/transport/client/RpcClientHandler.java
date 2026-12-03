package org.huaixu.rpc.transport.client;

import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import lombok.extern.slf4j.Slf4j;
import org.huaixu.rpc.protocol.MessageType;
import org.huaixu.rpc.protocol.RpcMessage;
import org.huaixu.rpc.protocol.RpcResponse;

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

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Client channel error, closing channel", cause);
        ctx.close();
    }
}
