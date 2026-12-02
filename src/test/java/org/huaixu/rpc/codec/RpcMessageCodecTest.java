package org.huaixu.rpc.codec;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.huaixu.rpc.protocol.MessageType;
import org.huaixu.rpc.protocol.RpcMessage;
import org.huaixu.rpc.protocol.RpcRequest;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class RpcMessageCodecTest {
    private EmbeddedChannel newChannel() {
        return new EmbeddedChannel(new RpcFrameDecoder(), new RpcMessageCodec());
    }

    private RpcMessage sampleRequest(long requestId, String name) {
        RpcRequest req = RpcRequest.builder()
                .interfaceName("org.huaixu.rpc.example.api.HelloService")
                .methodName("sayHello")
                .paramTypes(new Class<?>[]{String.class})
                .args(new Object[]{name})
                .build();
        return RpcMessage.request(requestId, req);
    }

    @Test
    void testNormalEncodeAndDecode() {
        EmbeddedChannel channel = newChannel();
        RpcMessage origin = sampleRequest(1001L, "netty");

        // 出站编码 RpcMessage -> ByteBuf
        assertTrue(channel.writeOutbound(origin));
        ByteBuf encoded = channel.readOutbound();
        assertNotNull(encoded);

        // 入站编码 RpcMessage <- ByteBuf
        assertTrue(channel.writeInbound(encoded));
        RpcMessage decoded = channel.readInbound();

        assertEquals(1001L, decoded.getRequestId());
        assertEquals(MessageType.REQUEST.getCode(), decoded.getMessageType());
        assertInstanceOf(RpcRequest.class, decoded.getBody());
        assertEquals("netty", ((RpcRequest) decoded.getBody()).getArgs()[0]);
    }

    @Test
    void testHeartbeatWithoutBody() {
        EmbeddedChannel channel = newChannel();
        RpcMessage ping = RpcMessage.ping(99L);

        channel.writeOutbound(ping);
        ByteBuf encoded = channel.readOutbound();
        assertEquals(20, encoded.readableBytes()); // 没有 body，整帧恰好 20 字节

        channel.writeInbound(encoded);
        RpcMessage decoded = channel.readInbound();
        assertEquals(99L, decoded.getRequestId());
        assertEquals(MessageType.PING.getCode(), decoded.getMessageType());
        assertNull(decoded.getBody());
    }

    @Test
    void testHalfPacketDecoding() {
        EmbeddedChannel channel = newChannel();
        channel.writeOutbound(sampleRequest(2001L, "SplitPacket"));
        ByteBuf full = channel.readOutbound();

        // 故意从第 10 字节劈成两半（甚至切在协议头中间！）
        ByteBuf part1 = full.retainedSlice(0, 10);
        ByteBuf part2 = full.retainedSlice(10, full.readableBytes() - 10);
        full.release();

        // 写入前半包：不够一帧，writeInbound 返回 false，读不到消息
        assertFalse(channel.writeInbound(part1));
        assertNull(channel.readInbound());

        // 写入后半包：拼齐完整一帧，成功解码！
        assertTrue(channel.writeInbound(part2));
        RpcMessage decoded = channel.readInbound();
        assertNotNull(decoded);
        assertEquals(2001L, decoded.getRequestId());
        assertEquals("SplitPacket", ((RpcRequest) decoded.getBody()).getArgs()[0]);
    }

    @Test
    void testStickyPacketDecoding() {
        EmbeddedChannel channel = newChannel();
        channel.writeOutbound(sampleRequest(3001L, "First"));
        channel.writeOutbound(sampleRequest(3002L, "Second"));
        ByteBuf buf1 = channel.readOutbound();
        ByteBuf buf2 = channel.readOutbound();

        // 合并成一个 ByteBuf，模拟两个包粘在一起到达
        ByteBuf merged = Unpooled.wrappedBuffer(buf1, buf2);
        assertTrue(channel.writeInbound(merged));

        RpcMessage msg1 = channel.readInbound();
        RpcMessage msg2 = channel.readInbound();
        assertNotNull(msg1);
        assertNotNull(msg2);
        assertEquals(3001L, msg1.getRequestId());
        assertEquals("First", ((RpcRequest) msg1.getBody()).getArgs()[0]);
        assertEquals(3002L, msg2.getRequestId());
        assertEquals("Second", ((RpcRequest) msg2.getBody()).getArgs()[0]);
        assertNull(channel.readInbound());
    }
}
