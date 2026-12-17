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
2. **原子校验**：`seckill.lua` 在一次脚本执行中检查库存与用户购买标记。校验通过后扣减 Redis 库存，并将用户加入该券的已购集合。
3. **异步投递**：应用生成订单 ID，通过 RabbitMQ 交换机将订单消息路由至秒杀队列。生产者发送调用成功返回后，接口即返回订单 ID，消费者随后落库。
4. **消费幂等**：消费者先检查消息处理标记，再按订单 ID 获取 Redisson 分布式锁，锁内二次检查。之后查询用户是否已购，执行带 `stock > 0` 条件的库存扣减并写入订单。处理成功后写入 Redis 消费标记并手动 ACK。订单表使用 `(user_id, voucher_id)` 联合唯一索引约束一人一券一单。

入口代码：[seckill.lua](src/main/resources/seckill.lua) · [SeckillOrderProducer](src/main/java/com/hmdp/mq/SeckillOrderProducer.java) · [SeckillOrderConsumer](src/main/java/com/hmdp/mq/SeckillOrderConsumer.java) · [秒杀模块架构说明](秒杀模块架构说明.md)

当前秒杀入口保留本地压测逻辑，使用随机用户 ID 并跳过登录校验。当前实现仍需完善消息投递失败后的 Redis 预扣补偿，以及消费端库存扣减和订单写入的事务边界。建议将该入口用于本地实验。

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
