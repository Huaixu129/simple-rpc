package org.huaixu.rpc.transport.client;

import org.huaixu.rpc.protocol.RpcResponse;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

public class PendingRequests {

    private final ConcurrentHashMap<Long, CompletableFuture<RpcResponse>> pending = new ConcurrentHashMap<>();

    public void put(long requestId, CompletableFuture<RpcResponse> future) {
        pending.put(requestId, future);
    }

    public void complete(long requestId, RpcResponse response) {
        CompletableFuture<RpcResponse> future = pending.remove(requestId);
        if (future != null) {
            future.complete(response);
        }
    }

    public void completeExceptionally(long requestId, Throwable cause) {
        CompletableFuture<RpcResponse> future = pending.remove(requestId);
        if (future != null) {
            future.completeExceptionally(cause);
        }
    }

    public void remove(long requestId) {
        pending.remove(requestId);
    }

    /**
     * 连接意外断开时，立即让所有在途请求失败，避免业务线程白白等到超时
     */
    public void failAll(Throwable cause) {
        pending.forEach((requestId, future) -> {
            if (pending.remove(requestId, future)) {
                future.completeExceptionally(cause);
            }
        });
    }
}
