package org.huaixu.rpc.codec;

import io.netty.handler.codec.LengthFieldBasedFrameDecoder;

/**
 * 20 字节协议头：
 * Magic(4B) | Ver(1B) | Type(1B) | Serial(1B) | Resv(1B) | RequestId(8B) | BodyLen(4B) | Body(NB)
 */
public class RpcFrameDecoder extends LengthFieldBasedFrameDecoder {
    // 1MB
    public static final int MAX_FRAME_LENGTH = 1024 * 1024;
    // Magic(4)+Ver(1)+Type(1)+Serial(1)+Resv(1)+ReqId(8)
    public static final int LENGTH_FIELD_OFFSET = 16;
    // BodyLen(4)
    public static final int LENGTH_FIELD_LENGTH = 4;
    // BodyLen 紧随其后就是 Body
    public static final int LENGTH_ADJUSTMENT = 0;
    // 不剥离协议头，交给 RpcMessageCodec 校验
    public static final int INITIAL_BYTES_TO_STRIP= 0;

    public RpcFrameDecoder() {
        super(MAX_FRAME_LENGTH, LENGTH_FIELD_OFFSET, LENGTH_FIELD_LENGTH, LENGTH_ADJUSTMENT, INITIAL_BYTES_TO_STRIP);
    }
}
