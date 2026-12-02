package org.huaixu.rpc.serializer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.huaixu.rpc.protocol.RpcMessage;
import org.huaixu.rpc.protocol.RpcRequest;

import java.io.IOException;

public class JsonSerializer implements Serializer {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public byte getCode() {
        return RpcMessage.SERIALIZABLE_JSON;
    }

    @Override
    public byte[] serialize(Object obj) {
        try {
            return objectMapper.writeValueAsBytes(obj);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("JSON serialize failed", e);
        }
    }

    @Override
    public <T> T deserialize(byte[] bytes, Class<T> clazz) {
        try {
            T result = objectMapper.readValue(bytes, clazz);
            if (result instanceof RpcRequest req && req.getArgs() != null && req.getParamTypes() != null) {
                Object[] args = req.getArgs();
                Class<?>[] paramTypes = req.getParamTypes();
                for (int i = 0; i < args.length; i++) {
                    if (args[i] != null && !paramTypes[i].isInstance(args[i])) {
                        args[i] = objectMapper.convertValue(args[i], paramTypes[i]);
                    }
                }
            }
            return result;
        } catch (IOException e) {
            throw new RuntimeException("JSON deserialize failed", e);
        }

    }
}
