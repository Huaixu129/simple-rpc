package org.huaixu.rpc.serializer;

public interface Serializer {

    // 序列化器编号 对应 serializerType
    byte getCode();

    byte[] serialize(Object obj);

    <T> T deserialize(byte[] bytes, Class<T> clazz);
}
