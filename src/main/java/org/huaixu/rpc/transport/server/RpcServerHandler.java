package org.huaixu.rpc.transport.server;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import lombok.extern.slf4j.Slf4j;
import org.huaixu.rpc.protocol.MessageType;
import org.huaixu.rpc.protocol.RpcMessage;
import org.huaixu.rpc.protocol.RpcRequest;
import org.huaixu.rpc.protocol.RpcResponse;
import org.huaixu.rpc.provider.ServiceProvider;

import java.lang.reflect.Method;

@Slf4j
public class RpcServerHandler extends SimpleChannelInboundHandler<RpcMessage> {

    private final ServiceProvider serviceProvider;

    public RpcServerHandler(ServiceProvider serviceProvider) {
        this.serviceProvider = serviceProvider;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RpcMessage msg) throws Exception {
        MessageType type = MessageType.fromCode(msg.getMessageType());
        if (type == MessageType.PING) {
            log.debug("Received REQUEST, requestId={}", msg.getRequestId());
            ctx.writeAndFlush(RpcMessage.pong(msg.getRequestId()));
            return;
        }

        if (type == MessageType.REQUEST) {
            RpcRequest request = (RpcRequest) msg.getBody();
            log.debug("Received REQUEST, requestId={}, request={}", msg.getRequestId(), request);
            RpcResponse response = handleRequest(request);
            // 透传原来的 requestId, 客户端才能匹配上 future
            ctx.writeAndFlush(RpcMessage.response(msg.getRequestId(), response));
        }
    }

    private RpcResponse handleRequest(RpcRequest request) {
        try {
            Object service = serviceProvider.getService(request.getInterfaceName());
            Method method = service.getClass().getMethod(request.getMethodName(), request.getParamTypes());
            Object result = method.invoke(service, request.getArgs());
            return RpcResponse.ok(result);
        } catch (Exception e) {
            log.error("Failed to invoke method: {}#{}", request.getInterfaceName(), request.getMethodName(), e);
            return RpcResponse.fail(e.getMessage());
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Server channel error, closing channel: {}", ctx.channel().remoteAddress(), cause);
        ctx.close();
    }
}
