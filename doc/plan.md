# Simple-RPC 手写计划与实现指南

> 目标：基于 **Netty 4.1 + Java 21** 手写一个极简但五脏俱全的 RPC 框架，重点巩固网络编程核心知识（自定义二进制协议、TCP 粘包/拆包、Netty Reactor 线程模型、Pipeline 编解码、全双工异步通信、心跳保活与线程隔离）。

---

## 一、项目包结构说明

源码根目录：`src/main/java/org/huaixu/rpc/`

```text
org.huaixu.rpc
├── protocol         # 自定义协议消息体 (RpcMessage, RpcRequest, RpcResponse, MessageType)
├── serializer       # 序列化接口与实现 (Serializer, JsonSerializer)
├── codec            # Netty 编解码器 & TCP 粘包/拆包处理 (RpcFrameDecoder, RpcMessageCodec)
├── transport        # Netty 网络传输层
│   ├── server       # 服务端启动与处理器 (NettyRpcServer, RpcServerHandler)
│   └── client       # 客户端连接与异步回调匹配 (NettyRpcClient, RpcClientHandler, PendingRequests)
├── provider         # 服务端本地服务注册表 (ServiceProvider)
├── proxy            # 客户端 JDK 动态代理 (RpcClientProxy)
└── example          # 端到端测试示例
    ├── api          # 公共接口 (HelloService)
    ├── server       # 服务实现与启动类 (HelloServiceImpl, ServerMain)
    └── client       # 客户端调用入口 (ClientMain)
```

---

## 二、分阶段进度清单

| 阶段 | 目标模块 | 核心网络编程知识点 | 验收标准 | 状态 |
| :--- | :--- | :--- | :--- | :---: |
| **阶段 1** | `protocol` + `serializer` | 二进制协议头设计、魔数校验、请求/响应模型、序列化解耦 | 定义好协议格式与对象，能完成对象 ↔ `byte[]` 转换 | [ ] |
| **阶段 2** | `codec` | TCP 字节流、粘包/拆包、`LengthFieldBasedFrameDecoder`、`ByteBuf` 读写指针 | 用 Netty `EmbeddedChannel` 写单测，模拟半包/粘包并正确解码 | [ ] |
| **阶段 3** | `transport` | Reactor 主从多线程模型、Pipeline 责任链、长连接复用、`requestId + CompletableFuture` 全双工异步匹配 | 客户端能发送 `RpcRequest` 并异步拿到对应的 `RpcResponse` | [ ] |
| **阶段 4** | `provider` + `proxy` + `example` | 服务端反射分发、客户端 JDK 动态代理 | 客户端像调用本地方法一样调用 `helloService.sayHello("Netty")` | [ ] |
| **阶段 5** | 健壮性增强（进阶） | 心跳保活 (`IdleStateHandler`)、调用超时控制、业务线程池隔离（避免阻塞 I/O 线程） | 慢请求不卡死 Netty 线程；空闲自动发心跳；超时自动清理回调 | [ ] |

---

## 三、详细步骤、原理与代码演示

### 阶段 1：定义私有协议与序列化

#### 1.1 二进制协议帧设计（固定 20 字节协议头 + 变长消息体）

```text
+---------------+---------+---------+------------+----------+---------------+---------------+---------------+
|  Magic (4B)   | Ver(1B) | Type(1B)| Serial(1B) | Resv(1B) | RequestId(8B) | BodyLen (4B)  | Body (N B)    |
+---------------+---------+---------+------------+----------+---------------+---------------+---------------+
0               4         5         6            7          8               16              20            20+N
```

- **Magic (`0xCAFEBABE`)**：魔数，快速识别并拒绝非法数据包。
- **Ver (`1`)**：协议版本号，方便后续演进。
- **Type**：消息类型（`1=REQUEST`, `2=RESPONSE`, `3=PING`, `4=PONG`）。
- **Serial**：序列化方式（`1=JSON`，后续可扩展 Kryo / Protobuf）。
- **Resv (`0`)**：保留字节，凑齐 4 字节对齐。
- **RequestId (`long`)**：多路复用的核心，用于将同一条 TCP 连接上乱序返回的响应匹配回对应的调用线程。
- **BodyLen (`int`)**：偏移量 `16`，占 `4` 字节，表示紧随其后的消息体长度。

#### 1.2 待实现清单
- [x] `protocol/MessageType.java`：定义 `REQUEST(1)`, `RESPONSE(2)`, `PING(3)`, `PONG(4)`。
- [x] `protocol/RpcRequest.java`：包含 `interfaceName`、`methodName`、`paramTypes` (`Class<?>[]`)、`args` (`Object[]`)，保留无参构造。
- [x] `protocol/RpcResponse.java`：包含 `data` (`Object`)、`error` (`String`)，保留无参构造。
- [x] `protocol/RpcMessage.java`：封装协议头字段 + `Object body`。
- [x] `serializer/Serializer.java` & `serializer/JsonSerializer.java`：基于 Jackson 实现对象与字节数组互转。

#### 1.3 代码演示

```java
// serializer/Serializer.java
public interface Serializer {
    byte getCode();
    byte[] serialize(Object obj);
    <T> T deserialize(byte[] bytes, Class<T> clazz);
}
```

> **注意**：使用 Jackson 反序列化 `Object[] args` 时，如果参数是自定义 POJO 可能会被反序列化成 `LinkedHashMap`。前期可先用 `String` / 基本类型跑通，后续在服务端反射调用前用 `objectMapper.convertValue(arg, paramTypes[i])` 做类型转换即可。

---

### 阶段 2：Netty 编解码器与粘包/拆包

#### 2.1 核心原理
TCP 是面向字节流的协议，没有“消息边界”概念。为了解决粘包/拆包，使用 Netty 提供的 `LengthFieldBasedFrameDecoder`：
- `maxFrameLength = 1024 * 1024`（单帧最大 1MB）
- `lengthFieldOffset = 16`（`BodyLen` 前面正好 16 字节）
- `lengthFieldLength = 4`（`BodyLen` 占 4 字节）
- `lengthAdjustment = 0`（`BodyLen` 就是紧随其后的 Body 长度）
- `initialBytesToStrip = 0`（保留完整协议头交给下一个解码器校验魔数）

#### 2.2 待实现清单
- [x] `codec/RpcFrameDecoder.java`：继承 `LengthFieldBasedFrameDecoder`。
- [x] `codec/RpcMessageCodec.java`：继承 `MessageToMessageCodec<ByteBuf, RpcMessage>` 实现编解码。
- [x] `src/test/java/org/huaixu/rpc/codec/RpcMessageCodecTest.java`：使用 `EmbeddedChannel` 模拟**正常包、半包（拆包）、粘包**并验证解码结果。

#### 2.3 代码演示

```java
// codec/RpcFrameDecoder.java
public class RpcFrameDecoder extends LengthFieldBasedFrameDecoder {
    public RpcFrameDecoder() {
        super(1024 * 1024, 16, 4, 0, 0);
    }
}
```

```java
// codec/RpcMessageCodec.java 核心片段
@ChannelHandler.Sharable
public class RpcMessageCodec extends MessageToMessageCodec<ByteBuf, RpcMessage> {
    private static final int MAGIC = 0xCAFEBABE;

    @Override
    protected void encode(ChannelHandlerContext ctx, RpcMessage msg, List<Object> out) {
        ByteBuf buf = ctx.alloc().buffer();
        buf.writeInt(MAGIC);
        buf.writeByte(msg.getVersion());
        buf.writeByte(msg.getMessageType());
        buf.writeByte(msg.getSerializerType());
        buf.writeByte(0); // reserved
        buf.writeLong(msg.getRequestId());

        byte[] bodyBytes = (msg.getBody() != null)
                ? serializer.serialize(msg.getBody())
                : new byte[0];
        buf.writeInt(bodyBytes.length);
        buf.writeBytes(bodyBytes);
        out.add(buf);
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        int magic = in.readInt();
        if (magic != MAGIC) {
            throw new IllegalArgumentException("Invalid magic number: " + Integer.toHexString(magic));
        }
        byte version = in.readByte();
        byte messageType = in.readByte();
        byte serializerType = in.readByte();
        in.readByte(); // skip reserved
        long requestId = in.readLong();
        int bodyLength = in.readInt();

        byte[] bodyBytes = new byte[bodyLength];
        in.readBytes(bodyBytes);

        Object body = null;
        if (bodyLength > 0) {
            Class<?> bodyClass = (messageType == MessageType.REQUEST.getCode())
                    ? RpcRequest.class : RpcResponse.class;
            body = serializer.deserialize(bodyBytes, bodyClass);
        }
        out.add(new RpcMessage(version, messageType, serializerType, requestId, body));
    }
}
```

---

### 阶段 3：Netty 服务端与客户端传输层

#### 3.1 服务端 (`transport/server/`)
- [x] `NettyRpcServer.java`：
  - 使用 `ServerBootstrap`，配置 `bossGroup = new NioEventLoopGroup(1)` 和 `workerGroup = new NioEventLoopGroup()`。
  - Pipeline 顺序：`new RpcFrameDecoder()` → `RpcMessageCodec`（可共享）→ `RpcServerHandler`。
  - **注意**：`RpcFrameDecoder` 是有状态的，绝对不能复用实例，必须在 `initChannel` 中每次 `new`。
- [x] `RpcServerHandler.java`：
  - 继承 `SimpleChannelInboundHandler<RpcMessage>`。
  - 收到 `REQUEST` 后，从 `ServiceProvider` 查找目标服务并反射调用，将结果包装为 `RpcResponse` 写回（**必须透传原请求的 `requestId`**）。

#### 3.2 客户端 (`transport/client/`)
- [x] `PendingRequests.java`：使用 `ConcurrentHashMap<Long, CompletableFuture<RpcResponse>>` 关联请求与异步响应。
- [x] `RpcClientHandler.java`：继承 `SimpleChannelInboundHandler<RpcMessage>`，收到 `RESPONSE` 后调用 `pendingRequests.complete(requestId, response)` 唤醒等待线程。
- [x] `NettyRpcClient.java`：使用 `Bootstrap` 建立并复用长连接，提供 `sendRequest(RpcRequest)` 方法。

#### 3.3 核心代码演示（异步请求-响应关联）

```java
// transport/client/PendingRequests.java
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

    public void remove(long requestId) {
        pending.remove(requestId);
    }
}
```

```java
// NettyRpcClient#sendRequest 核心片段
long requestId = idGenerator.incrementAndGet();
CompletableFuture<RpcResponse> future = new CompletableFuture<>();
pendingRequests.put(requestId, future);

RpcMessage msg = RpcMessage.request(requestId, rpcRequest);
channel.writeAndFlush(msg).addListener((ChannelFutureListener) f -> {
    if (!f.isSuccess()) {
        pendingRequests.remove(requestId);
        future.completeExceptionally(f.cause());
    }
});

try {
    return future.get(5, TimeUnit.SECONDS);
} catch (TimeoutException e) {
    pendingRequests.remove(requestId); // 超时必须清理，防止内存泄漏
    throw new RuntimeException("RPC call timeout, requestId=" + requestId, e);
}
```

---

### 阶段 4：本地服务注册与客户端动态代理

#### 4.1 待实现清单
- [x] `provider/ServiceProvider.java`：内部用 `ConcurrentHashMap<String, Object>` 保存 `接口全限定名 -> 服务实例`。
- [x] `proxy/RpcClientProxy.java`：基于 JDK `Proxy.newProxyInstance` 拦截方法调用，透明转发给 `NettyRpcClient`。
- [x] `example/api/HelloService.java`：定义测试接口 `String sayHello(String name);`。
- [x] `example/server/HelloServiceImpl.java` & `ServerMain.java`：注册服务并启动 Netty 服务端。
- [x] `example/client/ClientMain.java`：获取动态代理对象，发起单线程和多线程并发 RPC 调用。

#### 4.2 代码演示

```java
// proxy/RpcClientProxy.java 核心片段
@SuppressWarnings("unchecked")
public <T> T getProxy(Class<T> interfaceClass) {
    return (T) Proxy.newProxyInstance(
            interfaceClass.getClassLoader(),
            new Class<?>[]{interfaceClass},
            (proxy, method, args) -> {
                if (method.getDeclaringClass() == Object.class) {
                    return method.invoke(this, args);
                }
                RpcRequest request = new RpcRequest(
                        interfaceClass.getName(),
                        method.getName(),
                        method.getParameterTypes(),
                        args
                );
                RpcResponse response = client.sendRequest(request);
                if (response.getError() != null) {
                    throw new RuntimeException("Remote error: " + response.getError());
                }
                return response.getData();
            }
    );
}
```

---

### 阶段 5：网络健壮性增强（进阶必修）

跑通前 4 阶段后，按顺序补齐以下 3 项实战能力：

- [x] **心跳保活 (`IdleStateHandler`)**：
    客户端 Pipeline 头部加入 `new IdleStateHandler(0, 5, 0)`，触发 `WRITER_IDLE` 时自动发送 `PING`。
  - 服务端 Pipeline 头部加入 `new IdleStateHandler(15, 0, 0)`，收到 `PING` 回复 `PONG`；触发 `READER_IDLE` 时主动 `ctx.close()` 清理僵尸连接。
- [x] **业务线程池隔离**：
  - 在 `RpcServerHandler` 中不要直接在 Netty Worker EventLoop 线程执行反射调用，将耗时业务逻辑提交到独立的 `ExecutorService`，执行完毕后再调用 `ctx.writeAndFlush()`。
- [x] **优雅停机与断线重连**：
  - 注册 JVM ShutdownHook，调用 `shutdownGracefully()` 释放 EventLoopGroup 资源。
  - 客户端发送前检查 `channel.isActive()`，断线时尝试重连。
