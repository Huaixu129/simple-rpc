package org.huaixu.rpc.transport.server;

import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import lombok.extern.slf4j.Slf4j;
import org.huaixu.rpc.protocol.MessageType;
import org.huaixu.rpc.protocol.RpcMessage;
import org.huaixu.rpc.protocol.RpcRequest;
import org.huaixu.rpc.protocol.RpcResponse;
import org.huaixu.rpc.provider.ServiceProvider;

import java.lang.reflect.Method;
import java.util.concurrent.ExecutorService;

@Slf4j
@ChannelHandler.Sharable
public class RpcServerHandler extends SimpleChannelInboundHandler<RpcMessage> {

    private final ServiceProvider serviceProvider;
    private final ExecutorService bizExecutor;

    public RpcServerHandler(ServiceProvider serviceProvider, ExecutorService bizExecutor) {
        this.serviceProvider = serviceProvider;
        this.bizExecutor = bizExecutor;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, RpcMessage msg) {
        MessageType type = MessageType.fromCode(msg.getMessageType());
        if (type == MessageType.PING) {
            log.debug("Received PING from {}, requestId={}", ctx.channel().remoteAddress(), msg.getRequestId());
            // 心跳极轻量，直接在 I/O 线程回 PONG
            ctx.writeAndFlush(RpcMessage.pong(msg.getRequestId()));
            return;
        }

        if (type == MessageType.REQUEST) {
            RpcRequest request = (RpcRequest) msg.getBody();
            long requestId = msg.getRequestId();
            log.debug("Received REQUEST on I/O thread, requestId={}, request={}", requestId, request);

            // 业务线程池隔离：将可能耗时的业务反射调用丢给业务线程池，绝不阻塞 Netty Worker I/O 线程
            bizExecutor.execute(() -> {
                RpcResponse response = handleRequest(request);
                log.debug("Finished REQUEST on biz thread, requestId={}", requestId);
                // ctx.writeAndFlush 是线程安全的，Netty 会自动切换回该 Channel 绑定的 EventLoop 线程写出
                ctx.writeAndFlush(RpcMessage.response(requestId, response));
            });
        }
    }

    /**
     * 配合 IdleStateHandler 清理僵尸连接：
     * 超过设定时间未收到客户端任何数据（含心跳），主动断开释放连接资源
     */
    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent event && event.state() == IdleState.READER_IDLE) {
            log.warn("Reader idle timeout, closing zombie channel: {}", ctx.channel().remoteAddress());
            ctx.close();
            return;
        }
        super.userEventTriggered(ctx, evt);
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
