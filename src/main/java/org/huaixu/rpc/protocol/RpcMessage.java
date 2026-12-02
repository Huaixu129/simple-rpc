package org.huaixu.rpc.protocol;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 20 字节协议头：
 * Magic(4B) | Ver(1B) | Type(1B) | Serial(1B) | Resv(1B) | RequestId(8B) | BodyLen(4B) | Body(NB)
 * • 需要作为字段放在 RpcMessage 里的（5 个）：
 *       1. version (byte)：协议版本，默认 1。
 *       2. messageType (byte)：消息类型，取值来自 MessageType.getCode()。
 *       3. serializerType (byte)：序列化方式编号（如 1 代表 JSON）。
 *       4. requestId (long)：请求唯一 ID，用于匹配异步响应。
 *       5. body (Object)：消息载荷（RpcRequest、RpcResponse，心跳包时为 null）。
 * • 不需要放进 RpcMessage 的（3 个）：
 *       • Magic：固定魔数常量，只在编解码器里写入和校验。
 *       • Resv：预留对齐字节，编解码器固定写 0 / 跳过 1 字节。
 *       • BodyLen：编码时把 body 序列化成 byte[] 之后才能动态算出来，不需要提前存。
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class RpcMessage {
    public static final byte DEFAULT_VERSION = 1;
    public static final byte SERIALIZABLE_JSON = 1;

    private byte version;
    private byte messageType;
    private byte serializableType;
    private long requestId;
    private Object body;

    public static RpcMessage request(long requestId, RpcRequest body) {
        return RpcMessage.builder()
                .version(DEFAULT_VERSION)
                .messageType(MessageType.REQUEST.getCode())
                .serializableType(SERIALIZABLE_JSON)
                .requestId(requestId)
                .body(body)
                .build();
    }

    public static RpcMessage response(long requestId, RpcResponse body) {
        return RpcMessage.builder()
                .version(DEFAULT_VERSION)
                .messageType(MessageType.RESPONSE.getCode())
                .serializableType(SERIALIZABLE_JSON)
                .requestId(requestId)
                .body(body)
                .build();
    }

    public static RpcMessage ping(long requestId) {
        return RpcMessage.builder()
                .version(DEFAULT_VERSION)
                .messageType(MessageType.PING.getCode())
                .serializableType(SERIALIZABLE_JSON)
                .requestId(requestId)
                .build();
    }

    public static RpcMessage pong(long requestId) {
        return RpcMessage.builder()
                .version(DEFAULT_VERSION)
                .messageType(MessageType.PONG.getCode())
                .serializableType(SERIALIZABLE_JSON)
                .requestId(requestId)
                .build();
    }
}
