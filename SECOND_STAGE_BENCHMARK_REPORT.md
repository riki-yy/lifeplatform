# 秒杀接口第二轮分阶段性能压测

## 实际执行链路

受理入口是 `POST /voucher-order/seckill/{id}`。Controller 在隔离 Profile 下绑定测试身份，调用 `IVoucherOrderService.seckillVoucher`。Service 从用户上下文取得 ID，先通过 `RedisIdWorker.nextId("order")` 执行每日计数器的同步 Redis INCR，再生成消息 UUID、创建 `SeckillOrderMessage`、用应用的 Jackson `ObjectMapper` 序列化，最后同步执行内存预加载后的原生 `DefaultRedisScript`。Lua 使用库存、购买集合和单一待投递 ZSet 原子校验与写入，应用根据 Lua 返回码生成响应。 [Controller](src/main/java/com/hmdp/controller/VoucherOrderController.java) · [Service](src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java) · [Lua](src/main/resources/seckill.lua)

后台调度器通过认领 Lua 设置租约，按原始 JSON 反序列化后发送持久 MQ 消息。只有可路由的 Confirm ACK 才删除原始 ZSet 成员。消费者执行 Redis 幂等校验和 Redisson 锁，查询重复订单、更新 MySQL 库存并写入订单，随后记录状态并手动 ACK。待投递容量为 100,000，扫描间隔 100 ms，批量 32，待确认 64，租约 10 秒，Confirm 超时 3 秒，消费者 prefetch 为 1。 [投递配置](src/main/resources/application.yaml) · [认领与确认](src/main/java/com/hmdp/mq/SeckillOutboxDispatcher.java) · [消费者](src/main/java/com/hmdp/mq/SeckillOrderConsumer.java)

```mermaid
flowchart LR
    HTTP["HTTP / Tomcat / 用户上下文"] --> ID["RedisIdWorker / INCR"]
    ID --> Message["UUID / DTO / Jackson"]
    Message --> Lua["Lua / 校验 / 预扣 / 购买集合"]
    Lua --> Response["返回订单 ID"]
    Lua --> ZSet["原子暂存 ZSet"]
    ZSet --> Claim["定时认领与租约"]
    Claim --> Publish["持久化 RabbitMQ 投递"]
    Publish --> Confirm["可路由 Confirm ACK"]
    Confirm --> Remove["清理原始 ZSet 成员"]
    Publish --> Consumer["单消费者 / 幂等 / Redis 锁"]
    Consumer --> SQL["MySQL 库存与订单"]
    SQL --> ACK["手动 ACK"]
```

此前文件版本 Lua 在 `getSha1()` 的同步区内读取文件元数据。当前两个活跃脚本均由 `RedisScriptLoader` 在启动时读取 UTF-8 文本并预计算 SHA，保留原生 `EVALSHA` 及 `NOSCRIPT` 回退。上一轮 JAR 基准 5,155 QPS 来自单进程 Node 的 512 请求突发，与本轮的负载窗口和客户端配置不同。 [第一轮压测](BENCHMARK_REPORT.md) · [Redis 根因](BENCHMARK_ROOT_CAUSE_REPORT.md) · [可靠投递设计](RELIABLE_MESSAGE_DELIVERY.md) · [投递回归](RELIABLE_MESSAGE_TEST_REPORT.md) · [Lua 预加载](LUA_PRELOAD_OPTIMIZATION_REPORT.md)

## 环境和口径

- Windows 11 构建 26200，Intel Core i5-13500HX，20 个逻辑处理器，宿主机约 15.7 GiB 内存。实测 Node.js v20.20.2、Corretto 17.0.12，JAR 运行，`-Xms96m -Xmx256m -XX:ActiveProcessorCount=4`。应用、客户端和 Docker Desktop 共用宿主机。
- Docker Engine 29.0.1，Docker 虚拟机可见 20 个逻辑 CPU、约 7.62 GiB 内存。项目 `hmdp-reliable-it` 使用 Redis 7.4.12（AOF `everysec`）、RabbitMQ 4.4.2 和 MySQL 8.4.13，应用绑定 `127.0.0.1:18081`。Tomcat 上限 200 个工作线程。每轮使用独立测试用户与两倍请求预算的库存。HTTP/1.1 keep-alive，每条连接在收到上一响应后继续送下一请求。
- 发压校准固定 96 总连接，分别拆分给 1、2、4、8 进程。每种先做一次 1.4 秒热身，再做三次 2.4 秒窗口。首个矩阵在 256 并发冷建连时收到 121 次 `ECONNREFUSED`，应用此前仍可处理请求。正式矩阵改为分批预建该轮连接，用 A 路由预热连接，清空预热计时后在原连接上发压，避免将同时建连成本混入业务比较。先预热 F 及 D，正式使用 8 进程，按轮次交替 A→F 和 F→A。 [冷连试跑](target/second-matrix.ndjson)
- QPS 分母是对齐放量时刻至最后一个 HTTP 响应的墙钟时间。成功受理要求 HTTP 200 和业务 `success=true`；A 的成功代表空接口响应。延迟包括同机回环传输和客户端调度。Redis 和 JVM 资源用前后计数差及过程采样；短窗会跨入采样开销和少量后台活动。
- 宿主机可用内存低于 160 MiB、ZSet 达 30,000 或其配置上限的 65%（取更小值）、MQ 积压达 25,000 或超出 Broker 内存、磁盘保护线时停止。B～F 保留 Lua 的真实容量保护。

## 实验组

| 组 | 路由及同步处理 | 后台 |
| --- | --- | --- |
| A | 测试路由，绑定同类用户上下文，返回 `Result.ok(0L)` | 暂停 |
| B | 使用预制订单 ID、UUID、完整 JSON，执行真实 Lua 的 `outbox` 分支 | 暂停 |
| C | 先调用真实 RedisIdWorker，将 ID 填回预制 JSON，再执行相同 Lua | 暂停 |
| D | 测试路由调用真实 Service，依序执行 ID、UUID、DTO、序列化、Lua | 暂停 |
| E | 正式路由调用与 D 相同的 Service | 发压暂停，随后恢复并清空 |
| F | 与 E 相同的 HTTP 路由及同步逻辑 | 全程认领、发布、Confirm、消费、落库 |

A～D 与正式路由使用相同的 MVC 公共拦截器、测试身份绑定和 `Result` 响应结构。A 的响应 ID 较短。B 的预制 ID 长度也较生产 ID 短，C 在请求内以字符串替换 ID，因此 B→C 包含少量模板与载荷差异。D→E 只有路由及参数绑定差异，两组执行业务方法相同。历史 B/C 的 `benchmark` Lua 分支会跳过 ZSet，本轮阶段路由使用有真实 ZSet 写入的分支。

## 发压客户端校准

96 总连接，表中 QPS 和延迟为三轮中位数。CPU 核数按 CPU 时间增量折算，可超过 1。宿主 CPU 使用每轮过程采样峰值的中位数，内存、Tomcat 列取三轮中最极端的采样值。

| 客户端进程 | HTTP 总 QPS（最小–最大） | P50 / P95 / P99 ms | 最忙客户端 ELU | 客户端 / JVM 核 | 宿主 CPU | 可用内存最低 MiB | Tomcat 忙线程峰值 | 失败 / 请求 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 6,299（5,281–6,755） | 15.42 / 20.55 / 45.24 | 100% | 1.01 / 1.70 | 39% | 850 | 4 | 0 / 44,052 |
| 2 | 11,944（11,886–12,287） | 8.06 / 11.19 / 18.43 | 100% | 2.02 / 2.90 | 57% | 810 | 6 | 0 / 86,956 |
| 4 | 22,107（20,042–22,642） | 4.10 / 6.16 / 10.11 | 100% | 3.90 / 4.86 | 74% | 810 | 7 | 0 / 155,582 |
| 8 | 28,542（25,241–28,646） | 3.10 / 6.10 / 9.43 | 99% | 6.47 / 5.68 | 96% | 837 | 11 | 1 / 198,053 |

唯一失误为八进程第三轮的客户端 `EADDRINUSE`，无请求超时。四到八进程仍使中位吞吐增长约 29%，说明空路由仍受到发压端和同机 CPU 预算约束，28,542 QPS 是已测到的空接口容量。八进程发压能力高于秒杀业务路由，本轮用实际业务的客户端利用率和 4/8 进程专项对照检查其余量。最初校准中部分轮次先触及 30,000 请求保护上限，最终表采用提高 A 组预算后的完整时间窗。 [正式客户端原始数据](target/second-client-fixed.ndjson) · [触及预算的初测](target/second-client.ndjson)

## 短时峰值矩阵

各档每组 3 轮、每轮 1,536 请求。请求、受理为三轮合计，吞吐和延迟为逐轮计算后取中位数，区间为三轮最小–最大值，最大响应时间为三轮最大值。A 的受理列对应空接口的成功响应。

| 并发 | 组 | 请求 / 受理 | 总 QPS | 受理 QPS（区间） | P50 / P95 / P99 ms | 最大 ms |
| ---: | :---: | ---: | ---: | ---: | ---: | ---: |
| 32 | A | 4,608 / 4,608 | 28,444 | 28,444（26,947–29,538） | 0.78 / 1.84 / 2.60 | 4.82 |
| 32 | B | 4,608 / 4,608 | 12,908 | 12,908（11,725–13,964） | 2.07 / 3.06 / 3.90 | 21.64 |
| 32 | C | 4,608 / 4,608 | 9,783 | 9,783（7,078–9,846） | 2.96 / 4.79 / 6.87 | 10.09 |
| 32 | D | 4,608 / 4,608 | 9,600 | 9,600（8,777–10,039） | 3.00 / 4.38 / 5.47 | 8.59 |
| 32 | E | 4,608 / 4,608 | 9,540 | 9,540（9,366–10,240） | 2.96 / 3.91 / 5.25 | 6.66 |
| 32 | F | 4,608 / 4,608 | 9,309 | 9,309（9,143–9,366） | 3.13 / 4.34 / 5.29 | 9.60 |
| 64 | A | 4,608 / 4,608 | 27,429 | 27,429（26,034–30,118） | 1.50 / 3.42 / 4.68 | 6.74 |
| 64 | B | 4,608 / 4,608 | 16,168 | 16,168（11,130–18,963） | 3.36 / 5.77 / 7.17 | 13.90 |
| 64 | C | 4,608 / 4,608 | 10,593 | 10,593（8,393–11,378） | 5.02 / 8.43 / 12.14 | 24.50 |
| 64 | D | 4,608 / 4,608 | 11,378 | 11,378（10,172–12,094） | 5.04 / 7.62 / 9.18 | 15.45 |
| 64 | E | 4,608 / 4,608 | 11,636 | 11,636（9,974–12,488） | 5.16 / 6.86 / 8.00 | 17.00 |
| 64 | F | 4,608 / 4,608 | 11,549 | 11,549（10,240–11,907） | 5.10 / 7.61 / 8.38 | 10.46 |
| 96 | A | 4,608 / 4,608 | 21,041 | 21,041（13,593–30,118） | 2.64 / 4.72 / 5.96 | 16.81 |
| 96 | B | 4,608 / 4,608 | 12,488 | 12,488（10,240–18,286） | 6.26 / 11.22 / 13.93 | 22.49 |
| 96 | C | 4,608 / 4,608 | 11,549 | 11,549（5,103–12,094） | 7.73 / 10.05 / 11.04 | 47.41 |
| 96 | D | 4,608 / 4,608 | 11,725 | 11,725（9,783–11,907） | 7.62 / 10.01 / 11.29 | 19.43 |
| 96 | E | 4,608 / 4,608 | 9,846 | 9,846（9,309–12,590） | 8.93 / 12.21 / 13.70 | 22.06 |
| 96 | F | 4,608 / 4,608 | 7,758 | 7,758（7,680–11,212） | 9.57 / 18.89 / 24.84 | 40.82 |
| 128 | A | 4,608 / 4,608 | 28,444 | 28,444（22,925–33,391） | 3.60 / 5.54 / 6.72 | 11.00 |
| 128 | B | 4,608 / 4,608 | 17,655 | 17,655（11,907–18,506） | 6.18 / 9.26 / 11.33 | 41.10 |
| 128 | C | 4,608 / 4,608 | 11,212 | 11,212（9,253–12,694） | 10.03 / 13.46 / 14.91 | 38.88 |
| 128 | D | 4,608 / 4,608 | 11,636 | 11,636（11,636–11,907） | 9.75 / 13.69 / 15.22 | 18.15 |
| 128 | E | 4,608 / 4,608 | 12,000 | 12,000（11,130–12,488） | 10.08 / 12.41 / 13.85 | 17.35 |
| 128 | F | 4,608 / 4,608 | 11,050 | 11,050（10,971–11,378） | 10.14 / 13.80 / 14.72 | 17.45 |
| 256 | A | 4,608 / 4,608 | 28,444 | 28,444（22,588–28,444） | 6.92 / 10.83 / 14.23 | 20.76 |
| 256 | B | 4,608 / 4,608 | 18,286 | 18,286（15,208–19,443） | 11.92 / 18.02 / 19.54 | 26.34 |
| 256 | C | 4,608 / 4,608 | 12,190 | 12,190（11,549–12,387） | 19.25 / 24.47 / 27.43 | 32.34 |
| 256 | D | 4,608 / 4,608 | 12,000 | 12,000（11,815–13,714） | 18.81 / 22.68 / 27.39 | 30.18 |
| 256 | E | 4,608 / 4,608 | 13,017 | 13,017（10,240–13,838） | 17.89 / 24.68 / 27.19 | 38.33 |
| 256 | F | 4,608 / 4,608 | 12,000 | 12,000（12,000–13,357） | 17.98 / 24.26 / 27.17 | 31.20 |
| 512 | A | 4,608 / 4,608 | 16,168 | 16,168（15,360–19,200） | 18.23 / 37.63 / 39.76 | 52.14 |
| 512 | B | 4,608 / 4,608 | 14,491 | 14,491（8,828–15,515） | 26.32 / 37.24 / 40.02 | 95.86 |
| 512 | C | 4,608 / 4,608 | 8,828 | 8,828（8,828–10,240） | 50.14 / 57.02 / 63.24 | 81.48 |
| 512 | D | 4,608 / 4,608 | 11,050 | 11,050（10,521–11,130） | 41.19 / 50.42 / 53.28 | 56.25 |
| 512 | E | 4,608 / 4,608 | 9,783 | 9,783（8,258–10,039） | 46.07 / 52.87 / 54.72 | 73.81 |
| 512 | F | 4,608 / 4,608 | 9,846 | 9,846（7,046–10,105） | 47.31 / 53.19 / 60.36 | 94.30 |

三张图的曲线顺序均为 A、B、C、D、E、F。

```mermaid
xychart-beta
    title "成功受理吞吐"
    x-axis "HTTP 并发" [32, 64, 96, 128, 256, 512]
    y-axis "QPS" 0 --> 30000
    line [28444, 27429, 21041, 28444, 28444, 16168]
    line [12908, 16168, 12488, 17655, 18286, 14491]
    line [9783, 10593, 11549, 11212, 12190, 8828]
    line [9600, 11378, 11725, 11636, 12000, 11050]
    line [9540, 11636, 9846, 12000, 13017, 9783]
    line [9309, 11549, 7758, 11050, 12000, 9846]
```

```mermaid
xychart-beta
    title "HTTP P95"
    x-axis "HTTP 并发" [32, 64, 96, 128, 256, 512]
    y-axis "ms" 0 --> 60
    line [1.8, 3.4, 4.7, 5.5, 10.8, 37.6]
    line [3.1, 5.8, 11.2, 9.3, 18.0, 37.2]
    line [4.8, 8.4, 10.1, 13.5, 24.5, 57.0]
    line [4.4, 7.6, 10.0, 13.7, 22.7, 50.4]
    line [3.9, 6.9, 12.2, 12.4, 24.7, 52.9]
    line [4.3, 7.6, 18.9, 13.8, 24.3, 53.2]
```

```mermaid
xychart-beta
    title "HTTP P99"
    x-axis "HTTP 并发" [32, 64, 96, 128, 256, 512]
    y-axis "ms" 0 --> 70
    line [2.6, 4.7, 6.0, 6.7, 14.2, 39.8]
    line [3.9, 7.2, 13.9, 11.3, 19.5, 40.0]
    line [6.9, 12.1, 11.0, 14.9, 27.4, 63.2]
    line [5.5, 9.2, 11.3, 15.2, 27.4, 53.3]
    line [5.2, 8.0, 13.7, 13.8, 27.2, 54.7]
    line [5.3, 8.4, 24.8, 14.7, 27.2, 60.4]
```

[按轮记录和资源采样](target/second-matrix-warm.ndjson) · [应用日志](target/second-matrix-warm.log) · [汇总 JSON](target/second-stage-summary.json)

## HTTP 同步链路判断

以 128 并发为例，A→B 的受理吞吐下降 38%，P95 从 5.54 ms 上升到 9.26 ms。B 三轮各执行 1,536 次真实 EVALSHA，Redis 命令平均约 17.8～20.9 µs，Java 侧单次 Lua 调用 P95 中位数 7.34 ms。B→C 增加每请求一次 INCR，吞吐再下降 36%，P95 升至 13.46 ms。INCR 在服务端平均约 0.41～0.44 µs，RedisIdWorker 整体 P95 中位数 6.82 ms。Lua 与 INCR 的同步客户端访问及等待是当前入口最清晰的成本，服务端命令计算耗时不足以解释这些尾延迟。

C→D 的 QPS 为 11,212→11,636，P95 13.46→13.69 ms。D→E 为 11,636→12,000、13.69→12.41 ms，同一业务方法的路由差异小于短窗的波动。E→F 在 128 并发下降约 8%，P95 增加 1.39 ms；96 并发两组波动更大，64 并发未出现同方向变化。可观察到后台任务有同机资源竞争，但其影响幅度随实验档位变化，无法从邻组差值归因到某个后台组件。

F 组吞吐在 64 并发已进入约 11,000～12,000 QPS 区间，96 并发有一次上探至 11,212 QPS、另两轮低于 8,000 QPS。256 并发中位数为 12,000 QPS，单轮最高 13,357 QPS，三轮均受理 1,536 笔。512 并发补测中位数降为 9,846 QPS，P95 从 24.26 ms 升到 53.19 ms，P99 从 27.17 ms 升到 60.36 ms。512 补测需独立重启并重新预热；原矩阵在该档预建连接时收到本机 `EADDRINUSE`，补测使用有限次退避。1024 并发没有继续施压。 [512 补测数据](target/second-matrix-512.ndjson) · [512 应用日志](target/second-matrix-512.log)

矩阵 F 组最忙客户端的 ELU 中位数按档为 37%～54%，比空接口校准的 99%～100% 留有明显余量。矩阵的 HTTP 窗很短，资源采样常落在 HTTP 结束后，Tomcat 采样见到的 1～2 个忙线程不能用于判断峰值饱和。Tomcat 线程上限和 512 档延迟上升只表明应继续检查连接调度、线程排队与共享 Redis 客户端等待，尚未将排队唯一归因到某处。

## 正式矩阵的一致性

108 轮共完成 165,888 次请求，正式窗口内业务拒绝、HTTP 失败和超时均为 0。B～D 共 54 轮，每轮核对全部暂存 JSON 的用户、券、订单 ID 和合法的唯一 UUID，以及购买集合、原子预扣和零落库，校验完成后清理沙箱暂存。

E/F 各 18 轮，合计 55,296 笔受理、Confirm ACK、ZSet 删除和唯一 MySQL 订单。E 的 18 轮先确认暂存与受理数一致，再恢复调度和消费。每轮 Redis 与 MySQL 各剩 1,536 库存，终态 ZSet、RabbitMQ Ready、Unacked 和死信均为 0。F 的单轮采样峰值为 ZSet 1,504 条、RabbitMQ Ready 1,126 条，观察到的连接通道数合计最高 27。F 从首个 HTTP 请求算起，采样估计 Confirm 约 230～280 笔/s，MySQL 落库约 67～90 笔/s；后台指标包含采样延迟。 [矩阵与终态原始记录](target/second-matrix-warm.ndjson) · [512 档终态记录](target/second-matrix-512.ndjson)

## Java 阶段耗时和 JFR

96 并发详细模式，D 为 8,192 笔、F 为 2,048 笔。每格为平均 / P50 / P95 / P99，单位 ms，来自聚合直方图。MVC 前段从基准 Filter 进入到业务 Handler 前，含公用拦截器。MVC Handler 段含参数绑定、Controller 和 Service。响应写出从 Advice 到 `postHandle`，含 Jackson 与同步写出。各边界有包含关系，各阶段分位数分别统计。

| 阶段 | D | F |
| --- | ---: | ---: |
| Filter / MVC 路由 / Interceptor | 0.161 / 0.102 / 0.279 / 1.442 | 0.092 / 0.074 / 0.180 / 0.426 |
| 测试用户绑定 | 0.012 / 0.005 / 0.030 / 0.070 | 0.013 / 0.006 / 0.035 / 0.090 |
| MVC Handler 含 Controller | 10.930 / 11.010 / 16.777 / 28.312 | 12.173 / 12.583 / 16.777 / 17.826 |
| Service | 10.801 / 10.486 / 16.253 / 28.312 | 12.042 / 12.059 / 16.253 / 17.826 |
| RedisIdWorker | 5.379 / 4.981 / 8.913 / 18.874 | 6.051 / 6.029 / 9.437 / 10.486 |
| UUID | 0.029 / 0.003 / 0.035 / 0.786 | 0.007 / 0.003 / 0.027 / 0.066 |
| DTO 构造 | 0.0006 / 0.0002 / 0.0006 / 0.0087 | 0.0004 / 0.0001 / 0.0004 / 0.0102 |
| 消息 JSON | 0.012 / 0.006 / 0.030 / 0.082 | 0.008 / 0.004 / 0.028 / 0.074 |
| RedisTemplate Lua | 5.375 / 5.243 / 8.913 / 12.583 | 5.972 / 6.029 / 8.913 / 10.486 |
| 响应 JSON 及同步写出 | 0.217 / 0.139 / 0.557 / 1.835 | 0.234 / 0.164 / 0.623 / 1.901 |
| Filter 内 HTTP 服务时间 | 11.326 / 11.010 / 17.826 / 28.312 | 12.517 / 12.583 / 17.826 / 18.874 |

JFR 将应用线程的主要可解释业务阻塞定位到 `LettuceConnection.await` 等待命令 Future 完成。下表按事件开始时刻匹配 HTTP 窗口，阈值为 1 ms，累计时间为各线程等待之和。Tomcat 空闲线程等待任务的 park 另计，未用于业务归因。

| 窗口 | INCR Future 次数 / 累计 ms | Lua Future 次数 / 累计 ms | UUID monitor 次数 / 累计 ms | SHA monitor 次数 / 累计 ms |
| --- | ---: | ---: | ---: | ---: |
| D，基础计时 | 8,188 / 62,646 | 8,191 / 63,971 | 195 / 584 | 0 / 0 |
| F，基础计时 | 2,048 / 14,881 | 2,048 / 15,484 | 22 / 32 | 0 / 0 |
| D，详细计时 | 8,189 / 43,269 | 8,191 / 43,308 | 67 / 138 | 0 / 0 |
| F，详细计时 | 2,048 / 12,263 | 2,048 / 12,046 | 0 / 0 | 11 / 32 |

F 详细窗口捕获 11 次 SHA monitor 等待，最大 3.71 ms。没有观察到像旧文件版一样的大规模 SHA 锁队列。UUID 也有少量较长锁等待，D 基础窗口中最大 10.32 ms，但正式 C→D 的吞吐变化和 UUID 分位数均未显示它在本次负载下主导入口容量。CPU 样本观察到 ID 生成、Tomcat/MVC、Lua 客户端、消息和响应 JSON，D 基础窗口中响应 JSON 有 17 个 Tomcat 执行采样、ID 有 9 个。样本用于辨认热点，无法据此精确分摊 CPU 或网络调度成本。

JFR 同一次进程中，基础 / 详细窗口的 D 是 4,047 / 6,942 QPS，F 是 4,285 / 6,543 QPS。后运行的详细窗口更快，说明 JIT、负载时序与监控同时影响这些样本，不能据此量化详细计时的开销。正式矩阵只保留基础聚合和低频资源采样。 [阶段诊断 NDJSON](target/second-profile.ndjson) · [JFR](target/second-profile.jfr) · [窗口汇总](target/second-profile-jfr-summary.json)

Lettuce 专项使用其原生命令直方图，仍使用共享连接，I/O 与计算线程组配置均为 4。每组在 96 并发发起并成功执行 12,288 次请求，B 仅执行 EVALSHA，C/D 各执行同次数的 EVALSHA 和 INCR，Redis 命令计数中没有 EVAL 回退。单独加入指标依赖和详细计时，吞吐数据用于定位而不与普通 JAR 矩阵合并。

| 组 | 命令 | Redis 服务端平均 µs | Lettuce 完成 P50 / P95 / P99 ms | Java 阶段 P95 ms |
| --- | --- | ---: | ---: | ---: |
| B | EVALSHA | 45.60 | 5.701 / 12.779 / 20.447 | 14.680 |
| C | EVALSHA | 36.97 | 4.784 / 8.585 / 11.010 | 11.534 |
| C | INCR | 1.05 | 5.144 / 9.502 / 12.779 | 12.059 |
| D | EVALSHA | 31.33 | 3.899 / 7.340 / 10.813 | 9.961 |
| D | INCR | 0.95 | 4.358 / 7.372 / 10.289 | 9.961 |

C 的 JSON 模板替换 P95 为 7.4 µs。各命令的首响应与完成 P50/P95/P99 在直方图精度内相同。B～D 的 Redis 主线程区间均值约 0.38～0.42 核。时间主要消耗在等待客户端命令首响应的区间，Redis 服务端执行和首响应后的解码均未显示为主要限速。该区间仍同时包含 Windows 到 Docker 的通信、共享连接的 I/O 调度及事件循环队列，实验无法单独量化这几项。 [Lettuce 与 Redis 原始指标](target/second-lettuce.ndjson) · [专项应用日志](target/second-lettuce.log)

## 持续负载与资源

F 组用 96 个已建连接分三档限速。低档覆盖 20 秒，其余覆盖 15 秒。峰值含采样到的排空过程，各系统的计数时间不完全对齐，RabbitMQ Management 的 Ready 值有刷新滞后。

| 目标单/s | 时长 s | 实际成功受理 QPS | 受理数 | HTTP P50 / P95 / P99 ms | HTTP 结束时 MySQL / ZSet | ZSet / MQ Ready 峰值 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 30 | 19.97 | 30.04 | 600 | 4.51 / 6.95 / 9.42 | 597 / 3 | 4 / 2 |
| 80 | 14.99 | 80.03 | 1,200 | 3.90 / 5.36 / 6.37 | 942 / 8 | 10 / 202 |
| 400 | 15.01 | 399.68 | 6,000 | 3.85 / 5.53 / 6.82 | 881 / 2,032 | 2,032 / 4,474 |

30 单/s 在测试窗内没有持续积压。80 单/s 在窗口结束时已确认 1,192 笔，ZSet 暂存仅 8 条，但落库落后 258 笔，约在发压起点后 19.2 秒读到全部订单，25.6 秒验证队列归零。400 单/s 在第 8.3 秒有 1,118 条待投递、2,176 次 ACK，到第 15.1 秒有 2,032 条待投递、3,968 次 ACK、881 笔落库。HTTP 窗内估算每秒约 263 笔确认、58 笔落库，ZSet 约以 135 条/s 的速度增长。发起后约 22.6 秒全部认领、尝试发送和确认，90.9 秒读到全部 MySQL 订单，99.1 秒验证队列归零。三档最终共核对 7,800 个唯一订单，库存一致，无死信和投递失败。400 档在保持积压保护的前提下验证了入口能持续受理一段时间，同时暴露出投递和落库两级速率差。

| 400 单/s 资源 | 观测 |
| --- | --- |
| JVM / 宿主机 | 窗口均值 1.47 个逻辑核等量 CPU，系统 CPU 采样峰值 65.5%，宿主可用内存最低 824 MiB |
| 堆与 GC | 堆采样峰值 96 MiB，15 次年轻代回收共 29 ms，无 Full GC |
| Tomcat | 采样峰值 7 / 200 忙线程，未采集到可用于量化短时突发的内部队列深度 |
| Redis | 主线程约 0.08 核，已连接客户端采样峰值 76，Redis `used_memory` 峰值 3.42 MiB，三个档位 Slowlog 长度均无增长。Slowlog 阈值 10 ms |
| 容器 CPU / 内存 | Redis CPU 8.1%～9.1%，RabbitMQ 10.7%～17.3%，MySQL 17.4%～18.8%。采样内存峰值分别约 11、158、479 MiB。CPU 为 Docker 单核归一口径 |
| RabbitMQ | 观测峰值 26 个通道，Unacked 峰值 1，管理采样未见内存或磁盘告警 |
| MySQL | HTTP 结束时 10 个连接，3 个处于运行状态；InnoDB 行锁等待次数和耗时均为 0 |

持续窗口中的 MySQL CPU 和行锁数据不支持 CPU 或行锁饱和的解释。当前可确认的持续端到端约束是单消费者处理速率，数据库提交、Redis 幂等/锁、单消息处理循环和日志各自占用多少时间仍待分解。400 单/s 的 JFR 有 33 个执行采样落在消费者栈，4 个在认领投递调度器栈。 [限速实验与容器采样](target/second-sustained.ndjson) · [应用日志](target/second-sustained.log) · [JFR](target/second-sustained.jfr) · [JFR 汇总](target/second-sustained-jfr-summary.json) · [组件版本与 Slowlog](target/second-runtime-infra.txt)

## 更长突发与上限判断

F 组以 128 个预建连接各受理 8,192 请求。同一 JVM 先用四进程，再用八进程，各运行一次。两轮 HTTP 均无失败，分别在发压开始后的 133.1 秒和 125.9 秒通过库存、唯一订单、Confirm、队列与死信校验。

| 客户端进程 | HTTP 时长 s | 成功受理 QPS | P50 / P95 / P99 ms | 最忙客户端 ELU | 宿主 CPU 峰值 | Tomcat 忙线程峰值 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 1.897 | 4,318 | 28.71 / 41.49 / 47.62 | 99.1% | 98.3% | 99 / 200 |
| 8 | 1.274 | 6,430 | 16.87 / 28.54 / 36.48 | 86.5% | 99.5% | 88 / 200 |

更长突发中八进程的受理 QPS 高出约 49%，同机 CPU 已到约 99%，同时存在测试顺序与 JIT 阶段影响。1,536 请求的正式矩阵显示万级短时峰值，8,192 请求的补测没有延续同一吞吐。现有数据不能据此认定服务端上限，或者推断在独立客户端上能连续稳定维持万级受理。 [长突发 NDJSON](target/second-capacity.ndjson) · [应用日志](target/second-capacity.log)

- **已确认**。正式矩阵 F 在 256 并发测得 12,000 QPS 中位数，512 并发延迟上升且吞吐下降。可重复的同步成本主要出现在新增的一次或两次 Redis 往返。持续负载首先受落库处理速率约束，较高受理速率还会使 ZSet 投递积压。
- **有证据支持的解释**。业务线程主要等待共享 Lettuce 命令响应，更长的窗口还受到同机发压和 CPU 资源竞争的影响。共享连接的 I/O 调度是有待单独验证的候选因素。Redis 主线程、MySQL 行锁和 RabbitMQ 资源告警未呈现饱和证据。UUID、消息 JSON、稀疏 SHA 锁等待也不足以解释吞吐差。
- **尚未验证**。独立发压端的无积压容量，生产部署网络对 Redis 往返的贡献，Tomcat 内部排队与 Netty 线程调度的精确份额，以及消费者阶段中数据库提交与 Redis 锁的各自成本。

## 后续专项优先级

1. **先验证持续落库区间。** 在同一镜像、可靠投递参数和单消费者配置下，以 40、50、60、70 单/s 分别维持更长时间，观察真实 ACK 和队列斜率。按消费者接收、Redis 幂等与锁、MySQL 查询与提交、ACK 和日志记录延迟。事务边界问题继续作为独立的正确性任务处理。
2. **分离入口的 Redis 等待与同机调度。** 使用独立发压主机，重复 64、128、256 的多轮较大突发，用相同 JDK 和 CPU 限额对照 Docker 发布端口和容器同网络连接。记录 Lettuce EventLoop 的命令提交时间、首响应与业务线程恢复时间，以辨别共享连接排队、平台网络与 JVM 唤醒。保持订单 ID、Lua 业务和可靠投递语义。
3. **把投递层用独立速率验证。** 在消费能力保持原样时分别读 ZSet 增长、认领及 Publish/Confirm 的 TPS。用相同上限保护重跑接近和略高于 260 单/s 的入口负载，确认当前扫描间隔、批量和单次发送成本的份额。
4. **低优先级复核 UUID、序列化和 SHA。** 结合长窗和分离客户端复测稀疏锁事件。现有证据支持先处理同步 Redis 等待和下游能力。

## 代码、回归和复现

| 文件 | 本轮改动 |
| --- | --- |
| [SeckillBenchmark.java](src/main/java/com/hmdp/benchmark/SeckillBenchmark.java#L125) | 新增仅回环、仅测试 Profile 的阶段路由，预制合法消息，增加调度控制、库存与消息校验 |
| [BenchmarkTimings.java](src/main/java/com/hmdp/benchmark/BenchmarkTimings.java) · [StageWebTimings.java](src/main/java/com/hmdp/benchmark/StageWebTimings.java) | 聚合直方图及可选的横跨 MVC 与响应写出的诊断计时 |
| [VoucherOrderServiceImpl.java](src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java#L132) | 提取共用 ID 和脚本调用，测试分支复用真实实现。增加可选的 UUID、对象、序列化与模板耗时 |
| [SeckillOutboxDispatcher.java](src/main/java/com/hmdp/mq/SeckillOutboxDispatcher.java#L62) | 隔离 Profile 的调度暂停由测试控制，常规执行继续走原扫描、认领、投递和确认逻辑 |
| [second-stage.cjs](benchmark/second-stage.cjs) · [summarize-second-stage.cjs](benchmark/summarize-second-stage.cjs) · [SecondStageJfr.java](benchmark/SecondStageJfr.java) | 多进程发压、每秒统计、资源和一致性采样、聚合与 JFR 窗口分析 |
| [README.md](README.md) | 环境、复现命令及原始数据位置 |

`mvn -o "-Dspring.profiles.active=seckill-bench" package` 实跑 11 项测试，0 失败、0 错误、0 跳过。源码脚本 SHA1 仍为 `4db0901f4ab42fcfe01efa7d3d6f49bc092204f5` 和 `b8afc98fa07653c3001710841a20d4fd82c6913f`。用于预建连接矩阵的 JAR SHA256 为 `372cc43a241cf235247bea3dab9dc8e51694f43c185e29574a5947cadf0ecb1b`。 [Maven 日志](target/second-regression.log)

默认 Profile 的 MVC 映射只包含原秒杀路由，未注册压测路由。直接尝试压测路由的响应为 401，路由隔离以 MVC 映射记录为证。结束后 Redis 待投递和购买集合、MySQL 测试订单、主队列及死信队列的 Ready/Unacked 均为 0，三个专用容器已停止。 [默认 Profile 映射](target/second-default-mappings.log) · [隔离环境终态](target/second-final-verification.txt)

```powershell
docker compose -p hmdp-reliable-it -f benchmark/compose.yaml up -d
mvn -o "-DskipTests" package
$env:SECOND_CLIENT_COUNTS = '1,2,4,8'
node benchmark/second-stage.cjs target/repro-client client
$env:SECOND_PROCESSES = '8'
$env:SECOND_LEVELS = '96,128,64,32,256'
$env:SECOND_REQUESTS = '1536'
node benchmark/second-stage.cjs target/repro-matrix matrix
$env:SECOND_LEVELS = '512'
node benchmark/second-stage.cjs target/repro-512 matrix
$env:SECOND_LEVELS = '96,128,64,32,256,512'
node benchmark/second-stage.cjs target/repro-profile profile
$env:SECOND_JFR = '1'
node benchmark/second-stage.cjs target/repro-sustained sustained
Remove-Item Env:SECOND_JFR
$env:SECOND_REQUESTS = '8192'
node benchmark/second-stage.cjs target/repro-capacity capacity
node benchmark/summarize-second-stage.cjs target/repro-client.ndjson 'target/repro-matrix.ndjson;target/repro-512.ndjson' target/repro-profile.ndjson target/repro-sustained.ndjson target/repro-capacity.ndjson
docker compose -p hmdp-reliable-it -f benchmark/compose.yaml stop
```

JFR 统计通过 JDK 17 source launcher 运行 `java -cp $testClasspath benchmark/SecondStageJfr.java target/repro-profile.jfr target/repro-profile.ndjson`。可用 `benchmark/prepare-redis-probe.ps1` 生成包含 Jackson 的测试 classpath 文件，再用 PowerShell `(Get-Content -Raw target/root-classpath.txt).Trim()` 读取。Lettuce 原生延迟补测把两个可选 JAR（HdrHistogram 2.1.12 和 LatencyUtils 2.0.3）放入专用目录，用 `SECOND_LETTUCE_LIB` 指向该目录，再运行 `node benchmark/second-stage.cjs target/repro-lettuce lettuce`。Lettuce 补测使用 Boot PropertiesLauncher 加载诊断依赖，吞吐结论以普通打包 JAR 的正式矩阵为准。
