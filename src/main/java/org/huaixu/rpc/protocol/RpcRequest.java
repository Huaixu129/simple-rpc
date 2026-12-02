package org.huaixu.rpc.protocol;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serial;
import java.io.Serializable;
import java.util.HashMap;
import java.util.LinkedList;

@AllArgsConstructor
@NoArgsConstructor
@Builder
@Data
public class RpcRequest implements Serializable {
    @Serial
    private static final long serialVersionUID = -1857531160946405317L;

    private String interfaceName;
    private String methodName;
    private Class<?>[] paramTypes;
    private Object[] args;
}
