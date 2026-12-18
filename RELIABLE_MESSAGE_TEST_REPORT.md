# 可靠消息投递测试报告

## 环境与复现

- Windows 本机、Corretto 17.0.12、Maven 3.9.1、Node.js 24.24.0、Docker Engine 29.0.1。
- 隔离 Docker 项目 `hmdp-reliable-it`，Redis 7.4、RabbitMQ 4-management、MySQL 8.4。回归数据库为 `hmdp_reliable_regression`，集成数据库为 `hmdp_bench`。
- Spring Boot 2.3.12.RELEASE、Spring Rabbit 2.2.18.RELEASE、RabbitMQ Java Client 5.9.0。通过依赖 JAR 和 `javap` 核对实际 API。Return 先写入关联数据，确认回调再读取关联结果。
- 集成测试使用打包 JAR、`seckill-bench` Profile、4 个 Java 可见处理器、384 MiB 最大堆。测试租约 6 秒、确认超时 2 秒，生产默认分别为 10 秒和 3 秒。

在隔离测试端口空闲时运行以下命令。

```powershell
docker compose -p hmdp-reliable-it -f benchmark/compose.yaml up -d
mvn -o "-Dtest=SeckillOutboxDispatcherTest,NormalTest" package
node benchmark/reliable-delivery-it.cjs
docker compose -p hmdp-reliable-it -f benchmark/compose.yaml stop
```

脚本只使用项目名为 `hmdp-reliable-it` 的容器和本地测试端口，会停止该项目内的 RabbitMQ、临时取消路由绑定、暂时禁止 Redis `ZREM`，并强制中止脚本启动的 JVM。运行前为 MySQL 初始化留出时间。断言、状态样本和应用日志输出到 `target/reliable-delivery-it.ndjson` 和 `target/reliable-app-*.log`。

完整 Maven 回归使用已导入 `src/main/resources/db/hmdp.sql` 的独立数据库，以及 Redis DB 3 和同名 RabbitMQ vhost。执行日志见 `target/reliable-regression.log`。

```powershell
$env:SPRING_DATASOURCE_URL = 'jdbc:mysql://127.0.0.1:13306/hmdp_reliable_regression?useSSL=false&serverTimezone=Asia/Shanghai&allowPublicKeyRetrieval=true'
$env:MYSQL_PASSWORD = 'benchmark'
$env:SPRING_REDIS_PORT = '16379'
$env:SPRING_REDIS_DATABASE = '3'
$env:SPRING_RABBITMQ_HOST = '127.0.0.1'
$env:SPRING_RABBITMQ_PORT = '15673'
$env:SPRING_RABBITMQ_VIRTUAL_HOST = 'hmdp_reliable_regression'
$env:SPRING_RABBITMQ_USERNAME = 'benchmark'
$env:SPRING_RABBITMQ_PASSWORD = 'benchmark'
mvn -o test
```

## 验收记录

| 用例 | 验证方式与结果 |
| --- | --- |
| 正常秒杀流程 | 通过真实 HTTP 返回 orderId。检查 Redis 库存、购买标记及完整消息，发布成功后删除原始 JSON，MySQL 订单落库 |
| RabbitMQ 不可用 | 停止独立 RabbitMQ 后仍受理订单，Redis 库存已扣、买家已标记、ZSet 有 1 条且 MySQL 有 0 单。Broker 启动后清理 ZSet 并落一单 |
| Channel 耗尽 | 真实 Broker 协商单通道，消费者占用通道。发布异常计数增加 1，HTTP 成功受理、Redis 暂存 1 条、Redis 库存已扣、MySQL 暂无订单。以正常通道预算重启后确认、清理并落一单 |
| 应用重启恢复 | 分别在未认领、已认领未发送、Broker 确认后清理失败三个阶段强制终止 JVM，重启后清理 ZSet 并完成订单 |
| Confirm NACK | 注入 Spring 级确认回调。NACK 不触发删除，再次投递收到可路由 ACK 后才删除。Redis 租约到期后的重领由真实 Redis 用例覆盖 |
| Publisher Return | 通过 RabbitMQ 管理 API 暂时移除交换机到队列的绑定。观察到 Return 增加 1、NACK 不变、无可路由 ACK，ZSet 保留 1 条。恢复绑定后投递成功 |
| 确认超时与迟到回调 | 自动化测试注入无确认、迟到成功与迟到失败。尝试 ID 不同且全局消息 ID 相同，过期和迟到回调不会误释放另一尝试的容量 |
| 多实例原子认领 | 两个独立 Redis 客户端同时执行同一认领 Lua，仅一个返回该成员。有效租约内不可再领，到期可领，完成并删除后不可重建 |
| 消费幂等 | 真实 Broker 重投相同订单 ID 和消息 ID。MySQL 最终一单，剩余库存与仅扣减一次相符，队列和死信为空 |
| 积压容量 | 上限设为 1，第二个用户请求被拒，库存和购买标记保持预期。恢复扫描后可重新受理 |
| 原始 JSON 删除 | 更换字段顺序并加入空白，用同一订单内容重新发布。确认后按实际暂存的字符串删除 |
| 原有业务回归 | 库存不足、一人一单、异步下单及手动 ACK 通过。历史同步 Service 实现位于注释内，无可执行同步路由，源文件中相关代码保持原样。 完整 Maven 套件 9 项通过，0 失败、0 错误、0 跳过。 |

Redis 运行时配置实测为 `appendonly yes`、`appendfsync everysec`、`maxmemory-policy noeviction`、`dir /data`。待投递 Key 的 TTL 为 `-1`，正常重启后读到字节一致的 Member。生产 Redis 配置本次无法从仓库验证。

测试保留了故障快照。RabbitMQ 停机期间观察到 `sendErrors=1`，恢复后待投递量归零。移除路由时观察到 `returned=1, pending=1`，恢复路由后 `pending=0`。Redis 禁止 ZREM 时观察到 `cleanupErrors=1, pending=1`，重新允许清理和重启后完成重投。相关日志含生产者确认、消费者处理和 ACK 后队列收敛状态。

另用现有 `benchmark/run.cjs` 进行了 B、D、E 三组冒烟，2 并发、每组 1 轮、正式和热身各 0.2 秒。三组均完成，输出在 `target/reliable-matrix-smoke.ndjson`。

## 基础容量验证

8 并发，唯一用户，初始库存 500，发起 160 次请求。补测命令为 `node benchmark/reliable-delivery-it.cjs --performance`。详细数据位于 `target/reliable-capacity.ndjson`。

| 指标 | 实测 |
| --- | ---: |
| HTTP 请求数 / 受理数 | 160 / 160 |
| HTTP 总 QPS / 成功受理 QPS | 769.48 / 769.48 |
| HTTP P50 / P95 / P99 | 7.33 / 15.55 / 62.68 ms |
| 发送尝试 / Confirm 成功 / MySQL 新订单 | 160 / 160 / 160 |
| 发送尝试 / Confirm / MySQL 落库平均 TPS | 39.86 / 39.86 / 39.86 |
| 发送失败 / 超时 / 重试 | 0 / 0 / 0 |
| Redis 待投递量采样峰值 | 32 |
| RabbitMQ 就绪队列采样峰值 | 146 |
| 最终 Redis / MySQL 剩余库存 | 340 / 340 |
| 最终重复订单 / Redis 待投递 / RabbitMQ 未处理 / 死信 | 0 / 0 / 0 / 0 |

HTTP 发压窗口约 208 ms。后台 TPS 按 4.01 秒的完整观测窗口计算，包含最终状态核对。发压开始约 0.87 秒的快照中，160 条消息均获可路由 ACK，Redis 暂存归零。RabbitMQ 就绪消息采样从 146 逐步降到 0，约 2.93 秒的快照已读到 160 条 MySQL 订单。各状态经独立 API 读取，采样峰值可能低于瞬时峰值。该轮短负载中，消费者落库晚于消息投递完成，HTTP 受理量不能代表持续端到端容量。

## 边界与后续验证

- 真实 Broker 测试覆盖停机、通道不足、不可路由和恢复。NACK、确认超时与迟到回调通过可重复的测试夹具注入。
- 消费端同类调用绕过 `@Transactional` 代理。正常重复投递满足一单一次扣库，数据库故障发生在扣库与插入之间时仍有一致性风险。队列 TTL 和死信处理沿用既有配置。
- 当前部署验证范围为独立 Redis 的正常重启。异常断电下 AOF 的持久化窗口仍存在。
- 基础基准使用同机、短窗口测量。后续持续压测可扩大样本，分别记录 HTTP 受理、投递和 MySQL 落库速率，并对齐通道回收与积压曲线。历史脚本资源锁竞争可单独比较打包 JAR 和展开 Classpath 后再优化。
