# 黑马点评 · 生活服务平台

基于 Spring Boot 的本地生活服务平台后端，提供商户查询、热门探店笔记、笔记发布与点赞、关注与动态推送，以及优惠券秒杀功能。本项目基于黑马点评实战项目，个人实践重点是 **Redis + Token 分布式登录**和 **Redis + Lua + RabbitMQ 异步秒杀下单**。

## 技术栈

- **应用与持久化**：Java 8、Spring Boot 2.3.12、MyBatis-Plus、MySQL
- **缓存与并发控制**：Redis、Lua、Redisson
- **异步消息**：RabbitMQ、Spring AMQP
- **构建**：Maven

## 功能概览

| 模块 | 功能 |
| --- | --- |
| 用户 | 手机验证码登录、用户信息、签到与连续签到统计 |
| 商户 | 按名称或分类查询商户、查看商户详情、缓存热点查询 |
| 探店笔记 | 浏览热门笔记、查看详情、发布笔记、点赞与查看点赞用户 |
| 关注动态 | 关注与取关、查询共同关注。博主发布笔记时写入粉丝的 Redis ZSet 收件箱，粉丝按时间滚动分页拉取 |
| 优惠券 | 商户优惠券列表、新增秒杀券、秒杀资格校验与异步下单 |

## 核心实现

### Redis + Token 分布式登录

1. 服务端生成手机验证码并写入 Redis，登录时校验手机号与验证码。
2. 登录成功后生成 UUID Token，将用户摘要存入 Redis Hash `login:token:{token}` 并设置有效期。客户端在后续请求的 `authorization` 请求头中携带 Token，各应用实例从同一 Redis 读取登录状态。
3. `RefreshTokenInterceptor` 先运行。命中有效 Token 时将用户摘要写入 `UserHolder` 的 `ThreadLocal`，并延长 Redis 登录记录的有效期，请求结束时清理线程上下文。
4. `LoginInterceptor` 对受保护的接口检查当前用户，未登录时返回 HTTP 401。

入口代码：[UserServiceImpl](src/main/java/com/hmdp/service/impl/UserServiceImpl.java) · [MvcConfig](src/main/java/com/hmdp/config/MvcConfig.java)

### Redis + Lua + RabbitMQ 异步秒杀

1. **库存预热**：新增秒杀券时，将初始库存写入 Redis 的 `seckill:stock:{voucherId}`。
2. **原子受理**：Service 生成订单 ID 和全局消息 ID。`seckill.lua` 检查库存、已购集合及积压上限，一次执行完成预扣、购买标记和订单 JSON 暂存。接口返回订单 ID 时，订单处于异步受理阶段。
3. **后台投递**：定时任务从 `seckill:pending:messages` 认领到期成员并取得租约。RabbitMQ 确认 ACK 且无退回后，任务删除原始 JSON。失败时等待租约到期重试。
4. **消费幂等**：原有消费者使用全局消息 ID、Redisson 订单锁和 MySQL 订单校验，业务处理完成后手动 ACK。

后台任务配置位于 `application.yaml` 的 `seckill.outbox`。Redis 待投递数据无 TTL，部署时为 Redis 配置持久化数据目录、AOF 和 noeviction。测试 Compose 已挂载 Redis 数据卷。当前秒杀入口沿用本地实验身份逻辑。

[可靠投递架构与运行参数](RELIABLE_MESSAGE_DELIVERY.md) · [验收与复现命令](RELIABLE_MESSAGE_TEST_REPORT.md) · [历史秒杀架构](秒杀模块架构说明.md)

## 本地秒杀压测

需要 JDK 17、Maven、Node.js 18 或更高版本，以及可运行 Linux 容器的 Docker Compose。压测环境使用独立的 Redis、MySQL 和 RabbitMQ，容器映射及 Spring 服务均绑定 `127.0.0.1`。现有业务配置中的端口无需让出。准备四个可用端口 `13306`、`16379`、`15673`、`15674`，以及应用端口 `18081`。

在仓库根目录运行以下命令。MySQL 首次启动需要完成建表，应用启动日志出现 `Started HmDianPingApplication` 后再启动压测客户端。

```powershell
docker compose -f benchmark/compose.yaml up -d
mvn compile spring-boot:run "-Dspring-boot.run.profiles=seckill-bench"
```

另开终端运行客户端并汇总结果。同一个专用实例每次运行一套压测。原始数据输出在 `target`，每轮写入一条结果和多条资源快照。已有的输出文件会被保留，重跑时请指定新文件名。

```powershell
$env:BENCH_DOCKER_STATS = '1'
$env:BENCH_OUTPUT = 'target/seckill-bench.ndjson'
node benchmark/run.cjs
node benchmark/summarize.cjs target/seckill-bench.ndjson
```

如需核实单客户端吞吐是否受限，可在矩阵结束后保持同一压测应用运行，执行 `node benchmark/check-client.cjs`。该命令以 96 总并发对比单客户端和两个独立客户端进程，将各进程及合计 QPS 写入单独的 NDJSON。可通过 `BENCH_CLIENT_OUTPUT` 指定文件路径。

默认并发为 `32,64,96,128,256`，每组每档 30 秒、重复 3 次，先跑完整链路热身 10 秒，每轮正式计时前再按组热身最多 3 秒并重置数据。可用 `BENCH_CONCURRENCY`、`BENCH_SECONDS`、`BENCH_REPEATS`、`BENCH_WARMUP`、`BENCH_GROUPS` 调整。启用 `BENCH_DOCKER_STATS=1` 需要 Docker API 权限，其他监控指标通过本地应用和 RabbitMQ 管理 API 采样。

A–D 组访问 `/voucher-order/bench/{group}/{id}`，E 组使用原有 `/voucher-order/seckill/{id}`。仅压测 Profile 接收客户端的唯一用户 ID。D 组暂停监听器，E 组启动监听器。压测矩阵先等待 Redis 暂存投递完成，再清理本轮隔离测试队列和数据。D/E 每轮最多发起 140,000 次请求，触及上限、RabbitMQ 内存预警或磁盘下限时终止，并在原始数据中标记截断。该 Profile 只应对接本节启动的专用容器。

完成后用 Ctrl+C 停止专用 Spring 应用，随后运行 `docker compose -f benchmark/compose.yaml down` 停止压测容器。每次运行前后会执行原路由冒烟测试，检查成功受理、售罄拒绝、重复购买拒绝和 MySQL 落库。分析见 [BENCHMARK_REPORT.md](BENCHMARK_REPORT.md)。

第二阶段诊断在同一个本地 Profile 下使用 `--benchmark.root-cause=true` 启用观测。运行客户端前设置 `BENCH_ROOT_CAUSE=1`。Redis HTTP 对照选 `BENCH_GROUPS=GIB`，并发选 `1,4,16,32,64,96,128`；RabbitMQ 自然实验选 `E`，并发选 `256,320,384`。两次使用不同的 `BENCH_OUTPUT`。

直接 Java 对照可运行 `./benchmark/prepare-redis-probe.ps1`，根据 Maven 测试 classpath 装配探针，另外需要本地 Maven 缓存中的 HdrHistogram 2.1.12 和 LatencyUtils 2.0.3。探针参数依次为 Redis 主机、端口、每轮秒数、重复次数，以及可选的并发列表。Windows 在仓库根目录运行 `java -cp "target/root-probe/classes;target/root-probe/lib/*" RedisPathProbe 127.0.0.1 16379 2 1`。容器侧把相同文件挂到 Java 17 容器，接入 `hmdp-seckill-bench_default`，使用 `redis 6379`。将 `classes` 复制至容器本地文件系统可对照跨文件系统挂载。

可靠投递的单通道故障验证由 `benchmark/reliable-delivery-it.cjs` 启动隔离应用并完成恢复检查。原阶段验证及故障状态保留在历史根因诊断报告。JFR 可用 `RedisJfrSummary.java` 结合 HTTP 原始矩阵统计锁与 Future 等待。原始结果和诊断结论见 [BENCHMARK_ROOT_CAUSE_REPORT.md](BENCHMARK_ROOT_CAUSE_REPORT.md)。

Lua 预加载的固定批次对照使用 `docker compose -p hmdp-reliable-it -f benchmark/compose.yaml up -d` 启动专用依赖。对每份 JAR 运行 `node benchmark/lua-preload-http.cjs target/唯一结果前缀 -jar 对照版本.jar`。展开 Classpath 可将 `-jar 对照版本.jar` 换成 `-cp "该版本的 Maven 测试 classpath" com.hmdp.HmDianPingApplication`。脚本会启动和停止应用，每批等后台处理结束后核对 Redis、RabbitMQ 和 MySQL，保留 NDJSON、应用日志和 JFR。用 `node benchmark/summarize-lua-preload.cjs 基线.ndjson 优化版.ndjson` 汇总。 [本轮优化报告](LUA_PRELOAD_OPTIMIZATION_REPORT.md)

### 第二轮累加压测

使用 JDK 17、Node.js 20+ 和本机 Docker。确认 18081、16379、13306、15673、15674 专供测试，且隔离 Redis 的秒杀 ZSet 为空。工作目录为仓库根目录。脚本启动打包 JAR，绑定回环并使用 `seckill-bench`。B～E 暂停后台处理，B～D 在校验库存、购买标记和全部消息字段后清理测试 ZSet。E 恢复投递和消费，F 全程启用两者。E/F 都校验订单、库存、Confirm 和队列后再进入下一轮。

```powershell
docker compose -p hmdp-reliable-it -f benchmark/compose.yaml up -d
mvn -o "-DskipTests" package
$env:SECOND_CLIENT_COUNTS = '1,2,4,8'
node benchmark/second-stage.cjs target/my-client client
$env:SECOND_PROCESSES = '8'
$env:SECOND_REQUESTS = '1536'
$env:SECOND_LEVELS = '96,128,64,32,256,512'
node benchmark/second-stage.cjs target/my-matrix matrix
node benchmark/second-stage.cjs target/my-profile profile
$env:SECOND_JFR = '1'
node benchmark/second-stage.cjs target/my-sustained sustained
Remove-Item Env:SECOND_JFR
$env:SECOND_REQUESTS = '8192'
node benchmark/second-stage.cjs target/my-capacity capacity
node benchmark/summarize-second-stage.cjs target/my-client.ndjson target/my-matrix.ndjson target/my-profile.ndjson target/my-sustained.ndjson
docker compose -p hmdp-reliable-it -f benchmark/compose.yaml stop
```

默认矩阵为 32/64/96/128/256/512 连接、各三轮。矩阵先分批预建 Keep-Alive 连接。用 `SECOND_LEVELS`、`SECOND_GROUPS` 和 `SECOND_REPEATS` 控制子集，用 `SECOND_MEMORY_MIB` 设置宿主机空闲内存停止线。各运行前缀需唯一。NDJSON 和 JVM 日志保存在 `target/`，`profile` 或设置 `SECOND_JFR=1` 时还会保存 JFR。Lettuce 补测需要把 HdrHistogram 2.1.12、LatencyUtils 2.0.3 放到独立目录，以 `SECOND_LETTUCE_LIB` 指定该目录，再以 `lettuce` 模式运行。 [第二轮性能报告](SECOND_STAGE_BENCHMARK_REPORT.md)

### 商户缓存

商户详情采用 Cache Aside，查询未命中时回源 MySQL，为不存在的商户缓存短期空值以防止缓存穿透。更新商户时删除对应缓存。[CacheClient](src/main/java/com/hmdp/utils/CacheClient.java) 还提供互斥锁重建和逻辑过期重建两种热点缓存方案供实践。

## 本地运行

1. 准备 JDK 8、Maven、MySQL、Redis 和 RabbitMQ。
2. 在 MySQL 中创建 `hmdp` 数据库，选中该库后导入 [hmdp.sql](src/main/resources/db/hmdp.sql)。
3. 在 [application.yaml](src/main/resources/application.yaml) 中配置 MySQL、Redis 和 RabbitMQ 的连接地址及端口。启动前设置 `MYSQL_PASSWORD`，RabbitMQ 使用自定义密码时设置 `RABBITMQ_PASSWORD`。
4. 在项目根目录运行：

   ```bash
   mvn spring-boot:run
   ```

5. 服务默认监听 `8081`。可通过 `GET http://localhost:8081/shop-type/list` 验证应用启动。

本仓库提供后端接口。可用 Postman 等工具直接调用。短信验证码可在本地 DEBUG 日志中查看。

## 常用接口

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| `POST` | `/user/code?phone={phone}` | 生成登录验证码 |
| `POST` | `/user/login` | 提交含 `phone` 和 `code` 的 JSON，获取 Token |
| `GET` | `/user/me` | 使用 `authorization` 请求头查看当前用户 |
| `GET` | `/shop/{id}` | 查看商户详情 |
| `GET` | `/blog/hot` | 查看热门探店笔记 |
| `POST` | `/blog` | 发布探店笔记 |
| `GET` | `/blog/of/follow?lastId={timestamp}&offset={offset}` | 滚动读取关注动态 |
| `POST` | `/voucher/seckill` | 新增秒杀券并初始化 Redis 库存 |
| `POST` | `/voucher-order/seckill/{id}` | 使用秒杀券 ID 提交异步下单请求 |
