# 秒杀 Lua 脚本内存预加载

此前的展开 Classpath 诊断在 96 并发下测得文件版 Lua 3,341 次/s、内存版 26,246 次/s。文件版 Java 调用 P95 为 59.74 ms，`getSha1()` P95 为 58.98 ms，同期 Redis 平均执行约 15.19 µs。JFR 将主要等待定位到 `DefaultRedisScript.getSha1()` 的同步临界区调用 `ResourceScriptSource.isModified()` 检查文件修改时间。历史数字来自旧链路的直接 Java 实验。本报告重新测试了当前带 ZSet 和 Confirm 的完整链路。 [根因诊断](BENCHMARK_ROOT_CAUSE_REPORT.md)

```mermaid
flowchart LR
    File["类路径中的 Lua 文件"]
    Init["启动时读取 UTF-8 文本<br/>设置返回类型并缓存 SHA1"]
    Call["秒杀受理或后台认领"]
    Redis["RedisTemplate.execute"]
    Sha["DefaultRedisScript.getSha1<br/>使用内存脚本文本"]
    Evalsha["Redis EVALSHA"]
    Eval["NOSCRIPT 时回退 EVAL"]
    File --> Init
    Call --> Redis --> Sha --> Evalsha
    Init --> Sha
    Evalsha --> Eval
```

## 对照设置

- A 使用原版 `DefaultRedisScript.setLocation`。B 在启动时读取 UTF-8、调用 `setScriptText`、设置原返回类型并调用 `getSha1()`。生产代码继续使用原生 `DefaultRedisScript` 与 `RedisTemplate.execute`。
- JAR 和展开 Classpath 各自在同一种启动方式内比较。HTTP 使用 Corretto 17、4 个 Java 可见处理器、96 MiB 初始堆和 256 MiB 最大堆，连接隔离 Redis、RabbitMQ 与 MySQL。每批唯一用户和 1,024 初始库存，每轮发起 512 次请求。先做三次 64 并发热身，各档再热身一次，32、64、96、128、256 各做三次正式测量。
- 固定请求批次限制积压。HTTP 延迟覆盖每个请求的发送到响应，QPS 用本批 HTTP 完成时间计算。每轮随后等待下游收敛。认领、发送、Confirm 和 MySQL TPS 分别以从首个 HTTP 请求到对应计数首次采样达到本轮最终值的时长计算。观测约每 225 ms 完成一次，速率包含启动和采样延迟。
- 768 请求、384 MiB 最大堆的试跑因本机内存阈值提前停止，隔离环境确认暂存已清空后，改用上面的设置重跑。正式对照使用重跑结果。 [中断试跑](target/lua-jar-before.ndjson)

## 代码改动

```diff
- script.setLocation(new ClassPathResource(path));
+ try (InputStream input = new ClassPathResource(path).getInputStream()) {
+     script.setScriptText(StreamUtils.copyToString(input, StandardCharsets.UTF_8));
+ }
  script.setResultType(resultType);
+ script.getSha1();
```

| 位置 | 运行方式 |
|---|---|
| [RedisScriptLoader](src/main/java/com/hmdp/utils/RedisScriptLoader.java#L15) | 通用读取和预加载。读取失败时异常包含脚本路径并保留原始 I/O 原因。 |
| [VoucherOrderServiceImpl](src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java#L69) | 类初始化时创建唯一的 `seckill.lua` 脚本对象，返回类型仍为 `Long`。 |
| [SeckillOutboxDispatcher](src/main/java/com/hmdp/mq/SeckillOutboxDispatcher.java#L33) | 类初始化时创建唯一的 `seckill-claim.lua` 脚本对象，返回类型仍为 `List`。 |
| [SimpleRedisLock](src/main/java/com/hmdp/utils/SimpleRedisLock.java#L23) | `unlock.lua` 仍用文件资源，调用点位于旧同步下单的注释块，本次范围为活跃秒杀和认领。 |

调用方沿用既有 Redis keys、参数、序列化和返回值转换。预加载发生在 JVM 内，Redis 清除脚本缓存后可以按原机制从 `EVALSHA` 回退到 `EVAL`。

| 脚本 | 源码、A JAR、B JAR 的共同 SHA1 |
|---|---|
| `seckill.lua` | `4db0901f4ab42fcfe01efa7d3d6f49bc092204f5` |
| `seckill-claim.lua` | `b8afc98fa07653c3001710841a20d4fd82c6913f` |

单元测试同时以原 `setLocation` 和新预加载对象校验脚本文本、SHA1、返回类型，并验证缺失资源的异常。完整 Maven 套件 11 项通过，0 失败、0 错误。 [打包哈希](target/lua-sha1.json) · [Maven 日志](target/lua-optimized-build.log)

## 直接 Java 对照

沿用展开 Classpath 探针，使用当前版本的 `seckill.lua`，按正常模式向专用 ZSet 写入合成消息。96 并发，各轮预热 1 秒，预热后清空探针购买集合和 ZSet，再正式测 1 秒，共三个配对轮次。该探针没有投递和消费环节。首次试跑的预热与正式窗口共用积压，触发 Lua 拒绝，正式结果来自隔离清理后的重跑。 [原始数据](target/lua-direct.ndjson) · [锁等待汇总](target/lua-direct-locks.json) · [JFR](target/lua-direct.jfr) · [试跑数据](target/lua-direct-capped.ndjson)

| 指标 | 文件资源 A | 内存预加载 B |
|---|---:|---:|
| QPS | 6,039 | 49,733 |
| Java 调用 P50 / P95 / P99，ms | 15.49 / 32.60 / 35.13 | 1.85 / 2.66 / 3.62 |
| `getSha1()` 平均 / P95，ms | 15.127 / 31.982 | 0.000192 / 0.000300 |
| Lettuce 首响应 / 完成 P95，ms | 0.839 / 0.839 | 2.179 / 2.179 |
| Redis EVALSHA 平均，µs | 26.03 | 13.08 |
| JFR SHA 监视器等待 ≥1 ms，次数 | 15,188 | 0 |
| JFR SHA 监视器等待累计 / 最大，ms | 275,156.62 / 47.64 | 0 / 0 |

吞吐和分位延迟为三轮中位数，JFR 等待为正式窗口内跨线程累计。B 发送速率更高，Lettuce 的完成 P95 随之增大，而整个调用仍明显变短。入口的文件资源等待移除后，Redis 往返及客户端调度在直接调用中占比上升。

## 可靠投递回归

| 场景 | 验证结果 |
|---|---|
| 正常秒杀、售罄、一人一单、容量保护 | 原路由断言通过，Redis 修改和 MySQL 订单数量一致 |
| 原子暂存、原子认领、租约 | 暂停分发后验证持久化暂存，并发认领只有一次取得租约，未发送的认领在重启后恢复 |
| 发送失败、通道不足、租约重试 | 在隔离 Broker 停机和单通道夹具中验证消息仍在 ZSet，恢复后落库并清理 |
| Confirm ACK / NACK / Return | 真实 Broker 验证 ACK 和不可路由的 Return，NACK、超时与迟到回调由既有单元测试注入 |
| 重启恢复、消费幂等 | 覆盖暂存、认领、已发布但清理失败后的重启和重复投递，最终订单数符合预期 |
| Redis 脚本缓存清理 | 在专用 Redis 执行 `SCRIPT FLUSH SYNC` 后，观测到 2 次 EVALSHA 失败和 4 次 EVAL，两个原 SHA 均重新出现在 Redis，订单成功落库，库存归零 |

[故障回归原始记录](target/lua-reliable-regression.ndjson) · [清缓存场景应用日志](target/lua-reliable-app-8.log)

## 完整 HTTP 对照

QPS 和延迟为同一部署方式、同一并发档三轮的中位数，延迟单位 ms。失败数为三轮合计。下游 TPS 按各阶段计数首次达到最终值的窗口计算，积压为采样峰值。

### 打包 JAR

| 并发 | 总 QPS A / B | 受理 QPS A / B | 变化 | HTTP P50 A / B | HTTP P95 A / B | HTTP P99 A / B | Lua P95 A / B | 失败 A / B |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 32 | 3173 / 3477 | 3173 / 3477 | 9.6% | 9.66 / 8.72 | 17.01 / 12.76 | 18.34 / 13.58 | 15.73 / 1.44 | 0 / 0 |
| 64 | 3273 / 4803 | 3273 / 4803 | 46.7% | 17.91 / 11.71 | 34.73 / 19.14 | 38.92 / 20.85 | 31.46 / 1.64 | 0 / 0 |
| 96 | 3156 / 5155 | 3156 / 5155 | 63.3% | 26.45 / 17.08 | 51.76 / 32.06 | 56.12 / 35.39 | 50.33 / 2.23 | 0 / 0 |
| 128 | 3047 / 5129 | 3047 / 5129 | 68.3% | 37.51 / 20.33 | 68.61 / 41.89 | 72.55 / 44.55 | 65.01 / 1.97 | 0 / 0 |
| 256 | 2692 / 4657 | 2692 / 4657 | 73.0% | 68.12 / 40.56 | 145.03 / 85.00 | 151.03 / 87.69 | 96.47 / 1.84 | 0 / 0 |

| 并发 | 认领 TPS A / B | 投递 TPS A / B | Confirm ACK TPS A / B | 落库 TPS A / B | ZSet 峰值 A / B | Rabbit 就绪峰值 A / B |
|---:|---:|---:|---:|---:|---:|---:|
| 32 | 287.2 / 290.8 | 287.2 / 290.8 | 287.2 / 290.8 | 97.6 / 93.9 | 480 / 480 | 346 / 373 |
| 64 | 278.0 / 296.4 | 278.0 / 261.4 | 278.0 / 261.4 | 97.4 / 94.4 | 480 / 512 | 342 / 342 |
| 96 | 283.8 / 295.5 | 283.8 / 259.2 | 283.8 / 259.2 | 96.9 / 94.5 | 480 / 480 | 340 / 362 |
| 128 | 248.9 / 263.8 | 248.9 / 263.8 | 248.9 / 263.8 | 96.0 / 99.5 | 480 / 512 | 350 / 343 |
| 256 | 282.5 / 261.9 | 282.5 / 261.9 | 282.5 / 261.9 | 92.8 / 93.8 | 480 / 512 | 355 / 367 |

[基线数据](target/lua-jar-baseline.ndjson) · [优化数据](target/lua-jar-optimized.ndjson) · [基线应用日志](target/lua-jar-baseline.log) · [优化应用日志](target/lua-jar-optimized.log)

### 展开 Classpath

| 并发 | 总 QPS A / B | 受理 QPS A / B | 变化 | HTTP P50 A / B | HTTP P95 A / B | HTTP P99 A / B | Lua P95 A / B | 失败 A / B |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 32 | 2702 / 4419 | 2702 / 4419 | 63.5% | 11.35 / 6.95 | 21.51 / 9.54 | 26.49 / 11.35 | 19.92 / 1.38 | 0 / 0 |
| 64 | 2921 / 5774 | 2921 / 5774 | 97.7% | 19.46 / 9.97 | 40.12 / 16.85 | 44.60 / 19.23 | 35.65 / 1.70 | 0 / 0 |
| 96 | 2833 / 5309 | 2833 / 5309 | 87.4% | 29.70 / 16.25 | 56.76 / 29.25 | 61.72 / 33.08 | 56.62 / 2.10 | 0 / 0 |
| 128 | 2453 / 5142 | 2453 / 5142 | 109.6% | 46.06 / 21.54 | 82.15 / 41.98 | 87.51 / 44.69 | 83.89 / 1.97 | 0 / 0 |
| 256 | 2457 / 4734 | 2457 / 4734 | 92.7% | 74.33 / 39.93 | 149.38 / 82.51 | 155.64 / 85.30 | 104.86 / 2.10 | 0 / 0 |

| 并发 | 认领 TPS A / B | 投递 TPS A / B | Confirm ACK TPS A / B | 落库 TPS A / B | ZSet 峰值 A / B | Rabbit 就绪峰值 A / B |
|---:|---:|---:|---:|---:|---:|---:|
| 32 | 285.9 / 294.0 | 285.9 / 294.0 | 285.9 / 294.0 | 92.8 / 94.1 | 480 / 488 | 401 / 353 |
| 64 | 286.2 / 264.7 | 286.2 / 264.7 | 286.2 / 264.7 | 96.1 / 95.4 | 480 / 512 | 349 / 355 |
| 96 | 282.7 / 299.2 | 276.2 / 294.4 | 276.2 / 294.4 | 93.1 / 95.8 | 480 / 480 | 357 / 353 |
| 128 | 276.5 / 260.1 | 276.5 / 260.1 | 276.5 / 260.1 | 97.7 / 94.6 | 480 / 480 | 343 / 352 |
| 256 | 276.4 / 263.3 | 276.4 / 263.3 | 276.4 / 258.4 | 91.0 / 99.9 | 480 / 512 | 352 / 342 |

[基线数据](target/lua-expanded-baseline.ndjson) · [优化数据](target/lua-expanded-optimized.ndjson) · [基线应用日志](target/lua-expanded-baseline.log) · [优化应用日志](target/lua-expanded-optimized.log)

## HTTP 的 SHA 锁与资源观测

下表是三轮正式请求窗口内，JFR 中栈上包含 `DefaultRedisScript.getSha1` 且达到 1 ms 采集阈值的 Java 监视器等待。累计时长是各线程等待之和。JFR 汇总只统计 HTTP 工作线程，后台认领使用同一预加载工具。

| 并发 | JAR 次数 A / B | JAR 累计等待 ms A / B | 展开 Classpath 次数 A / B | 展开 Classpath 累计等待 ms A / B |
|---:|---:|---:|---:|---:|
| 32 | 1,316 / 0 | 10,085 / 0 | 1,343 / 0 | 14,015 / 0 |
| 64 | 1,387 / 0 | 23,325 / 0 | 1,408 / 0 | 26,808 / 0 |
| 96 | 1,409 / 0 | 37,041 / 0 | 1,423 / 0 | 38,429 / 0 |
| 128 | 1,411 / 0 | 44,075 / 0 | 1,456 / 0 | 57,099 / 0 |
| 256 | 1,439 / 0 | 60,405 / 0 | 1,449 / 0 | 71,342 / 0 |

[JAR A 锁汇总](target/lua-jar-baseline-locks.json) · [JAR B 锁汇总](target/lua-jar-optimized-locks.json) · [展开 A 锁汇总](target/lua-expanded-baseline-locks.json) · [展开 B 锁汇总](target/lua-expanded-optimized-locks.json)

[JAR A JFR](target/lua-jar-baseline.jfr) · [JAR B JFR](target/lua-jar-optimized.jfr) · [展开 A JFR](target/lua-expanded-baseline.jfr) · [展开 B JFR](target/lua-expanded-optimized.jfr)

| 指标 | JAR A / B | 展开 Classpath A / B |
|---|---:|---:|
| 宿主机 CPU 采样峰值 | 40% / 57% | 83% / 47% |
| JVM CPU 采样峰值，占宿主机 | 14% / 13% | 13% / 9% |
| 最少可用内存，MiB | 3,153 / 1,551 | 2,634 / 2,311 |
| JVM 堆采样峰值，MiB | 110 / 83 | 117 / 92 |
| 96 并发 GC 次数 / GC ms，中位数 | 6 次 7 ms / 8 次 8 ms | 5 次 6 ms / 7 次 6 ms |
| 96 并发 Redis 主线程核用量，轮内均值的中位数 | 0.053 / 0.051 | 0.056 / 0.053 |
| 96 并发压测客户端 CPU 核用量中位数 | 0.62 / 1.19 | 0.69 / 0.96 |
| 96 并发客户端事件循环利用率中位数 | 70% / 100% | 65% / 100% |

CPU、GC 与 Redis 命令统计采样覆盖接收前后的清空窗口，独立于直接 Java 实验中的短时峰值。Redis 慢查询缓冲区各次采样为零。MySQL 连接数采样均为 10，行锁等待计数增量为零。HTTP 流量集中在短窗口，应用资源轮询在洪峰后开始，Tomcat 轮询主要看到空闲和监控线程。HTTP 工作线程在洪峰内的等待位置以 JFR 为准，CPU 和忙线程轮询峰值不能用来确定瞬时饱和点。

## 一致性、瓶颈与后续验证

- 60 轮正式测量合计 30,720 次请求并全部成功受理。每轮都核对 512 个 ACK、512 条唯一订单、Redis 与 MySQL 各剩 512 库存、ZSet 暂存归零，以及 Broker 即时待投递和未确认消息均为零。死信队列为空。正式窗口的发送错误和重试计数均无新增。各轮证据位于对应 NDJSON 的 `verified` 和 `round` 记录。
- 96 并发同部署对照中，JAR 受理中位数从 3,156 升至 5,155 次/s，展开 Classpath 从 2,833 升至 5,309 次/s。JAR 受理范围从 2,547–3,191 移至 4,867–5,186，展开 Classpath 从 2,658–3,022 移至 4,028–6,267。两种方式的 Lua P95 都降到约 2 ms，长 SHA 锁等待在优化版未被观测到。客户端优化后接近满载，当前数据用于比较固定批次受理延迟，长期入口上限还需独立发压机和持续流量实验。
- 端到端速度仍由下游清空积压决定。96 并发优化版从首个请求算起，约 259–294 条/s 完成发布确认，约 94–96 单/s 落库。每批清空耗时的中位数仍在约 5.3–5.4 秒。入口变快会使领先于落库的积压更快形成，持续试验应同时跟踪受理、Confirm、落库和队列增长率。
- 暂无继续实现无锁 `RedisScript` 的性能依据。直接 Java 对照的 SHA P95 约 0.3 µs，HTTP 中未见达到采样阈值的 SHA 排队。后续优先细分消费者的 Redis 锁、MySQL 操作和 ACK 耗时，并用有余量的客户端复测入口。消费者事务同类调用问题仍按已有待办跟踪。
