package org.huaixu.rpc.protocol;


import lombok.Getter;

@Getter
public enum MessageType {
    REQUEST(1),
    RESPONSE(2),
    PING(3),
    PONG(4);

    private final byte code;

    MessageType(int code) {
        this.code = (byte) code;
    }

    public static MessageType fromCode(byte code) {
        for (MessageType type : values()) {
            if (type.code == code) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknow MessageType code: " + code);
    }
}
