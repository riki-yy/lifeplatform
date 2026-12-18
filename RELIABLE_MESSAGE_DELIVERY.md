# 异步秒杀可靠消息投递

原链路先在 Redis 预扣，再由 HTTP 线程调用 RabbitMQ。发布失败时，Redis 已扣库存和标记已购，MySQL 没有订单，用户重试会被一人一单规则拒绝。通道耗尽的原始数据与 Lua 性能诊断分别见两份历史报告。本次保留原有 Lua 资源加载方式和 RabbitMQ 通道配置。 [压测](BENCHMARK_REPORT.md) · [根因诊断](BENCHMARK_ROOT_CAUSE_REPORT.md)

## 架构

```mermaid
flowchart LR
    subgraph Before[改造前]
        A[HTTP] --> B[Lua 预扣]
        B --> C[HTTP 线程发布 RabbitMQ]
        C --> D[消费者落库]
    end
    subgraph After[改造后]
        E[HTTP] --> F[Lua 预扣并暂存]
        F --> Z[(Redis ZSet)]
        F --> G[返回订单 ID]
        Z --> H[定时任务认领]
        H --> I[RabbitMQ]
        I --> J[消费者落库并手动 ACK]
        I -->|发布 ACK 且消息可路由| H
        H -->|ZREM 原始成员| Z
    end
```

## 七步流程

1. Service 调用现有 `RedisIdWorker` 生成订单 ID，生成 UUID 作为全局消息 ID，构造现有 `SeckillOrderMessage` 并序列化为 JSON。
2. Lua 检查库存、一人一单和积压容量。完成参数、Key 类型、库存格式与容量检查后，在同一次脚本执行中扣库存、写入已购 Set 并执行 `ZADD`。业务返回码为 `0` 受理、`1` 库存不足、`2` 重复购买、`3` 待投递容量已满、`4` 参数或 Redis 数据异常。Lua 保证原子可见，发生运行时错误时不会自动回滚。
3. `POST /voucher-order/seckill/{id}` 成功返回原有响应结构中的 `orderId`。成功表示已受理，消息将在后台投递并由消费者落库。
4. 定时任务按可用确认容量认领，保留原始 JSON，并反序列化交给 Producer。同步发送异常和确认超时释放本次尝试的容量，后续扫描按租约重试。单条消息异常不会中断批次。
5. 认领 Lua 使用 Redis `TIME`，一次执行读取 `score <= now` 的有限批次并将其 Score 推进到 `now + lease`。多个实例共享同一时间基准，脚本避免有效租约内重复认领。
6. Producer 使用消息中已有的 `orderId` 和 `messageId`。每次发送生成新的关联 ID，原始 JSON 与全局消息 ID 随关联对象传递。RabbitMQ 消息体和属性中的 `messageId` 一致，沿用原拓扑和持久消息。
7. Spring Rabbit 2.2.18 使用 `CorrelationData.getReturnedMessage()`。该版本先将 Return 写入关联对象，再交付对应确认结果。只有 ACK 且关联对象无 Return 时才以原始 JSON 执行 `ZREM`。NACK、Return、同步异常、超时或清理失败均等待已有租约超时。迟到成功仍可清理，迟到失败不会修改 Redis 记录。

```mermaid
sequenceDiagram
    participant C as 客户端
    participant S as Service
    participant R as Redis
    participant P as 定时任务
    participant B as RabbitMQ
    C->>S: POST 秒杀
    S->>R: Lua 校验、预扣、暂存
    R-->>S: 受理成功
    S-->>C: orderId
    P->>R: Lua 认领到期消息
    R-->>P: 原始 JSON
    P->>B: 持久发布，关联本次尝试
    alt ACK 且无 Return
        B-->>P: Confirm ACK
        P->>R: ZREM 原始 JSON
    else Return、NACK、异常或超时
        Note over P,R: 保留成员，等待租约到期
    end
```

## 暂存结构与运行参数

| 项目 | 值 |
| --- | --- |
| ZSet Key | `seckill:pending:messages` |
| Member | 完整且不可变的订单 JSON |
| Score | 下一次允许投递的 Redis 时间戳，毫秒 |
| TTL | 无 |
| 投递实例 | 每个启用后台任务的应用实例均可扫描 |

| `seckill.outbox` 配置 | 默认 | 用途 |
| --- | ---: | --- |
| `enabled` | `true` | 控制后台任务，禁用时 HTTP 仍可暂存直到达到积压上限 |
| `scan-interval-ms` | 100 | 每轮结束后的扫描间隔 |
| `batch-size` | 32 | 单次最多认领量 |
| `lease-time-ms` | 10000 | 认领后的重试间隔，配置应覆盖正常批次发布和确认 |
| `confirm-timeout-ms` | 3000 | 本地确认容量的超时阈值 |
| `max-in-flight` | 64 | 单实例未确认尝试容量 |
| `max-pending-messages` | 100000 | Redis ZSet 全局成员上限，包含租约中的成员 |

此前隔离环境协商通道上限为 256，生产者与监听器共享连接。初值 64 为共享连接上的消费者、管理操作、确认后通道归还以及超时尝试预留空间。多实例各自限制本地投递量，部署时应结合实际连接和通道预算验证。这组初值用于基本验证，性能结论以测试报告为准。 [历史通道诊断](BENCHMARK_ROOT_CAUSE_REPORT.md)

任务每十秒记录 Redis 总量、到期量、待确认量、认领、发送尝试、成功 ACK、NACK、Return、同步发送异常、确认超时、实际删除数和清理失败数。连续三次快照存在到期积压或失败计数增加时输出告警。Score 只用于判断是否可投递，日志使用积压趋势判断持续积压。

## 恢复与持久化

- 暂存后、认领后或发布后进程中止，重启后的后台实例会扫描 Redis。认领过但未确认清理的成员等租约到期。发布结果未知、成功确认迟到或 Redis 清理失败时，允许再次投递同一条逻辑消息。
- 投递语义是在 Redis 保留暂存数据、RabbitMQ 最终恢复且后台继续重试时至少一次投递。Broker 的成功确认允许清理 ZSet，订单最终落库由原有消费者负责。消息 ID 幂等标记、分布式锁、数据库订单校验与手动 ACK 沿用现有实现。
- Redis 运行实例需要持久化数据目录，建议使用 `appendonly yes`、`appendfsync everysec`、`maxmemory-policy noeviction`。测试容器使用持久卷映射 `/data`。在配置修改前用 `CONFIG GET appendonly appendfsync maxmemory-policy dir` 和 `INFO persistence` 核对运行实例。生产 Redis 全局配置与数据目录应由部署方核对。
- `everysec` 在异常宕机时通常仍有约一秒的数据丢失窗口，在 I/O 异常时可能更长。达到内存上限时 noeviction 会使需要分配内存的写入失败。Lua 涉及当前独立 Redis 上的库存、购买标记与全局 ZSet，部署到 Redis Cluster 需要重新处理跨 Key 的 slot 约束。
- 原有消费者中 `handleSeckillOrder` 自调用同类的 `@Transactional processOrder`，按默认 Spring 代理方式不会经过事务拦截。库存扣减与订单写入之间有故障窗口。当前改造依赖正常消费分支的幂等校验，没有改变既有消费者异常处理。详见 [测试报告](RELIABLE_MESSAGE_TEST_REPORT.md)。

## 代码位置

| 位置 | 职责 |
| --- | --- |
| [VoucherOrderServiceImpl](src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java) | ID 生成、订单 JSON、返回码 |
| [seckill.lua](src/main/resources/seckill.lua) | 校验与原子暂存 |
| [seckill-claim.lua](src/main/resources/seckill-claim.lua) | Redis 时间及原子租约 |
| [SeckillOutboxDispatcher](src/main/java/com/hmdp/mq/SeckillOutboxDispatcher.java) | 扫描、容量、确认、清理及指标 |
| [SeckillOrderProducer](src/main/java/com/hmdp/mq/SeckillOrderProducer.java) | 持久发布、尝试 ID、Return 与 Confirm |
| [application.yaml](src/main/resources/application.yaml) | 运行参数 |
| [reliable-delivery-it.cjs](benchmark/reliable-delivery-it.cjs) | 独立中间件测试与基准 |
