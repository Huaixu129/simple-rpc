package org.huaixu.rpc.codec.serializer;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.huaixu.rpc.protocol.RpcRequest;
import org.huaixu.rpc.protocol.RpcResponse;
import org.huaixu.rpc.serializer.JsonSerializer;
import org.huaixu.rpc.serializer.Serializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

@Slf4j
public class JsonSerializerTest {
    private final Serializer serializer = new JsonSerializer();

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    static class User {
        private String name;
        private int age;
    }

    @Test
    void testSerializeAndDeserializeRpcRequest() {
        RpcRequest origin = RpcRequest.builder()
                .interfaceName("org.huaixu.rpc.example.api.HelloService")
                .methodName("greet")
                .paramTypes(new Class<?>[]{String.class, User.class})
                .args(new Object[]{"hello", new User("huaixu", 22)})
                .build();

        byte[] bytes = serializer.serialize(origin);
        log.info("RpcRequest JSON: {}", new String(bytes, StandardCharsets.UTF_8));

        RpcRequest decoded = serializer.deserialize(bytes, RpcRequest.class);

        assertEquals(origin.getInterfaceName(), decoded.getInterfaceName());
        assertEquals(origin.getMethodName(), decoded.getMethodName());
        assertArrayEquals(origin.getParamTypes(), decoded.getParamTypes());
        assertEquals("hello", decoded.getArgs()[0]);
        assertInstanceOf(User.class, decoded.getArgs()[1]);
        assertEquals(new User("huaixu", 22), decoded.getArgs()[1]);
    }

    @Test
    void testSerializeAndDeserializeRpcResponse() {
        RpcResponse okResp = RpcResponse.ok("Hello Netty!");
        byte[] okBytes = serializer.serialize(okResp);
        log.info("RpcResponse OK JSON: {}", new String(okBytes, StandardCharsets.UTF_8));

        RpcResponse decodedOk = serializer.deserialize(okBytes, RpcResponse.class);
        assertEquals("Hello Netty!", decodedOk.getData());
        assertNull(decodedOk.getError());

        RpcResponse failResp = RpcResponse.fail("Service not found");
        byte[] failBytes = serializer.serialize(failResp);
        RpcResponse decodedFail = serializer.deserialize(failBytes, RpcResponse.class);
        assertNull(decodedFail.getData());
        assertEquals("Service not found", decodedFail.getError());
    }
}
