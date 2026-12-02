package org.huaixu.rpc.protocol;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serial;
import java.io.Serializable;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RpcResponse implements Serializable {

    @Serial
    private static final long serialVersionUID = 6702351138535581487L;

    private Object data;
    private String error;

    public static RpcResponse ok(Object data) {
        return RpcResponse.builder().data(data).build();
    }

    public static RpcResponse fail(String error) {
        return RpcResponse.builder().error(error).build();
    }
}
