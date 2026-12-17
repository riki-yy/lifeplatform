-- 1.参数列表
-- 1.1.优惠券id
local voucherId = ARGV[1]
-- 1.2.用户id
local userId = ARGV[2]
-- 1.3.订单id
local orderId = ARGV[3]

-- 2.数据key
-- 2.1.库存key
-- 拼接前缀和优惠券id，检查用户是否已经购买过
local stockKey = 'seckill:stock:' .. voucherId --存的值是库存数量
-- 2.2.订单key
local orderKey = 'seckill:order:' .. voucherId --存的是已经购买过该优惠券的用户集合

-- 3.脚本业务
-- 3.1.判断库存是否充足 get stockKey
local stock = redis.call('get', stockKey)
if(stock == nil or tonumber(stock) <= 0) then
    -- 3.2.库存不足，返回1
    return 1
end


-- 3.2.判断用户是否已经下过单 SISMEMBER orderKey userId
if(redis.call('sismember', orderKey, userId) == 1) then
    -- 3.3.存在，说明是重复下单，返回2
    return 2
end

-- 3.4.扣库存 incrby stockKey -1
redis.call('incrby', stockKey, -1)
-- 3.5.下单（保存用户）sadd orderKey userId 加到集合中
redis.call('sadd', orderKey, userId)

-- 3.6.记录订单到Redis，用于后续MQ发送和幂等性校验
--定时任务（如每5分钟执行一次）：
--1. 扫描 Redis 中状态为 pending 的订单记录
--2. 去数据库查这个订单是否存在
--3. 如果数据库有订单 → 标记 Redis 中为 completed
--4. 如果数据库无订单 且 超过一定时间（如30分钟）→
--→ 回滚 Redis：库存 +1，移除用户已购标记
--→ 或者重新发送MQ消息尝试落库

--local orderInfoKey = 'seckill:order:info:' .. orderId
--redis.call('hmset', orderInfoKey, 'userId', userId, 'voucherId', voucherId, 'status', 'pending')
--redis.call('expire', orderInfoKey, 600)  -- 10分钟过期
return 0