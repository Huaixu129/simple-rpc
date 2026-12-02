package org.huaixu.rpc.codec;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToMessageCodec;
import lombok.extern.slf4j.Slf4j;
import org.huaixu.rpc.protocol.MessageType;
import org.huaixu.rpc.protocol.RpcMessage;
import org.huaixu.rpc.protocol.RpcRequest;
import org.huaixu.rpc.protocol.RpcResponse;
import org.huaixu.rpc.serializer.JsonSerializer;
import org.huaixu.rpc.serializer.Serializer;

import java.util.List;

@Slf4j
@ChannelHandler.Sharable
public class RpcMessageCodec extends MessageToMessageCodec<ByteBuf, RpcMessage> {

    private static final int MAGIC = 0xCAFEBABE;
    public final Serializer serializer = new JsonSerializer();

    @Override
    protected void encode(ChannelHandlerContext ctx, RpcMessage msg, List<Object> out) {
        ByteBuf buf = ctx.alloc().buffer();

        // 20字节协议头
        buf.writeInt(MAGIC);
        buf.writeByte(msg.getVersion());
        buf.writeByte(msg.getMessageType());
        buf.writeByte(msg.getSerializableType());
        buf.writeByte(0);
        buf.writeLong(msg.getRequestId());

        // 序列化消息体并写入长度+内容
        byte[] bodyBytes = (msg.getBody() != null)
                ? serializer.serialize(msg.getBody())
                : new byte[0];
        buf.writeInt(bodyBytes.length);
        buf.writeBytes(bodyBytes);

        out.add(buf);
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        // 读取并校验协议头
        int magic = in.readInt();
        if (magic != MAGIC) {
            throw new IllegalArgumentException("Invalid magic number 0x" + Integer.toHexString(magic));
        }
        byte version = in.readByte();
        byte messageTypeCode = in.readByte();
        byte serializerType = in.readByte();
        // 跳过 reserved 预留字节
        in.readByte();
        long requestId = in.readLong();
        int bodyLength = in.readInt();

        // 读取消息体并按消息类型反序列化
        Object body = null;
        if (bodyLength > 0) {
            byte[] bodyBytes = new byte[bodyLength];
            in.readBytes(bodyBytes);

            MessageType type = MessageType.fromCode(messageTypeCode);
            body = switch (type) {
                case REQUEST -> serializer.deserialize(bodyBytes, RpcRequest.class);
                case RESPONSE -> serializer.deserialize(bodyBytes, RpcResponse.class);
                case PING, PONG -> null;
            };
        }

        RpcMessage msg = RpcMessage.builder()
                .version(version)
                .messageType(messageTypeCode)
                .serializableType(serializerType)
                .requestId(requestId)
                .body(body)
                .build();
        log.debug("Decoded message: {}", msg);
        out.add(msg);
    }
}
