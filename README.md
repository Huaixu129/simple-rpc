# simple-rpc

一个基于 **Java 21 + Netty 4.1** 从零手写的极简 RPC 框架，聚焦于网络编程与分布式通信的核心底层实现（无多余治理组件，代码清晰易读）。

---

## 核心特性

- **自定义二进制协议**：固定 20 字节协议头 + 变长消息体，支持魔数校验、版本号、消息类型与序列化扩展。
- **TCP 粘包/拆包处理**：基于 `LengthFieldBasedFrameDecoder` 与自定义 `RpcMessageCodec` 实现帧切分与协议编解码，并附带 Netty `EmbeddedChannel` 单元测试验证半包与粘包场景。
- **全双工长连接多路复用**：基于 `requestId + ConcurrentHashMap<Long, CompletableFuture<RpcResponse>>` 实现单条 TCP 连接上的多线程并发调用与乱序响应精准匹配，支持调用超时自动清理防内存泄漏。
- **心跳保活与僵尸连接清理**：基于 `IdleStateHandler` 实现客户端 5s 写空闲自动发送 `PING`、服务端 15s 读空闲自动关闭僵尸连接。
- **业务线程池隔离**：服务端 Netty Worker EventLoop 仅负责网络 I/O 与心跳，业务反射调用卸载至独立线程池（`rpc-biz-worker`），避免慢业务阻塞 I/O 线程。
- **连接可靠性与优雅停机**：客户端支持断线快速失败（`channelInactive` 唤醒在途请求）与自动重连；服务端注册 JVM ShutdownHook 优雅释放 `EventLoopGroup` 与业务线程池。
- **透明远程调用**：客户端基于 JDK 动态代理（`RpcClientProxy`），像调用本地接口一样发起远程调用。

---

## 整体调用流程

```text
[Client 业务线程]                                          [Server Netty Worker + 业务线程池]
       │                                                                    │
  helloService.sayHello("Netty")                                            │
       ▼                                                                    │
  RpcClientProxy (JDK 动态代理)                                              │
       ▼                                                                    │
  NettyRpcClient.sendRequest()                                              │
  ├─ 生成 requestId，登记 PendingRequests                                     │
  ├─ channel.writeAndFlush(RpcMessage) ──▶ RpcMessageCodec.encode           │
  │                                               │                         │
  │                                        ═════ TCP ═════                  │
  │                                               ▼                         │
  │                                        RpcFrameDecoder (粘包/拆包)        │
  │                                               ▼                         │
  │                                        RpcMessageCodec.decode           │
  │                                               ▼                         │
  │                                        RpcServerHandler                 │
  │                                        └─ 提交至 bizExecutor 反射执行     │
  │                                           └─ 透传 requestId 写回响应     │
  │                                               │                         │
  │                                        ═════ TCP ═════                  │
  │                                               ▼                         │
  │  ◀── future.complete(response) ◀── RpcClientHandler.channelRead0        │
  ▼                                                                         │
  业务线程被唤醒，返回方法结果
```

---

## 自定义二进制协议格式

协议采用 **20 字节固定长度协议头 + 变长消息体**（网络字节序 / Big-Endian）：

```text
+---------------+---------+---------+------------+----------+---------------+---------------+---------------+
|  Magic (4B)   | Ver(1B) | Type(1B)| Serial(1B) | Resv(1B) | RequestId(8B) | BodyLen (4B)  | Body (N B)    |
+---------------+---------+---------+------------+----------+---------------+---------------+---------------+
0               4         5         6            7          8               16              20            20+N
```

| 字段 | 长度 | 说明 |
| :--- | :---: | :--- |
| `Magic` | 4B | 固定魔数 `0xCAFEBABE`，用于快速识别非法数据包 |
| `Ver` | 1B | 协议版本号（默认 `1`） |
| `Type` | 1B | 消息类型：`1=REQUEST`, `2=RESPONSE`, `3=PING`, `4=PONG` |
| `Serial` | 1B | 序列化方式：`1=JSON`（预留扩展口） |
| `Resv` | 1B | 预留字节，凑齐 4 字节对齐 |
| `RequestId` | 8B | 全局递增请求 ID，用于多路复用与异步响应匹配 |
| `BodyLen` | 4B | 消息体字节长度（心跳包为 `0`） |
| `Body` | NB | 序列化后的 `RpcRequest` 或 `RpcResponse` 字节数组 |

---

## 项目结构

```text
src
├── main
│   ├── java/org/huaixu/rpc
│   │   ├── protocol          # 协议模型：MessageType, RpcMessage, RpcRequest, RpcResponse
│   │   ├── serializer        # 序列化层：Serializer, JsonSerializer
│   │   ├── codec             # Netty 编解码：RpcFrameDecoder, RpcMessageCodec
│   │   ├── transport
│   │   │   ├── server        # 服务端：NettyRpcServer, RpcServerHandler
│   │   │   └── client        # 客户端：NettyRpcClient, RpcClientHandler, PendingRequests
│   │   ├── provider          # 服务端本地服务注册表：ServiceProvider
│   │   ├── proxy             # 客户端动态代理：RpcClientProxy
│   │   └── example           # 端到端演示：HelloService, ServerMain, ClientMain
│   └── resources
│       └── logback.xml       # 打印 [%thread]，便于观察 EventLoop 与业务线程调度
└── test
    └── java/org/huaixu/rpc
        ├── serializer        # JsonSerializerTest（含自定义 POJO 参数还原验证）
        └── codec             # RpcMessageCodecTest（基于 EmbeddedChannel 验证编解码、半包、粘包）
```

---

## 快速开始

### 环境要求
- JDK 21+
- Maven 3.8+

### 1. 运行端到端示例
1. 启动服务端：运行 `org.huaixu.rpc.example.server.ServerMain`（默认监听 `8080` 端口）。
2. 启动客户端：运行 `org.huaixu.rpc.example.client.ClientMain`，将自动执行单次同步调用与多线程并发复用调用。

### 2. 运行单元测试
```bash
mvn test
```

---

## 技术栈

- **网络通信**：Netty 4.1 (`netty-all`)
- **序列化**：Jackson (`jackson-databind`)
- **日志**：SLF4J + Logback
- **工具 / 测试**：Lombok、JUnit 5
