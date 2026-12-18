-- 0:受理  1:库存不足  2:重复购买  3:积压已满  4:参数或 Redis 数据异常
local voucherId, userId, messageJson, maxPending = ARGV[1], ARGV[2], ARGV[3], tonumber(ARGV[4])
local pendingKey = KEYS[1]
local benchmarkOnly = ARGV[5] == 'benchmark'
if not voucherId or not voucherId:match('^%d+$') or not userId or not userId:match('^%d+$')
        or not pendingKey or not maxPending or maxPending <= 0 or maxPending % 1 ~= 0
        or (not benchmarkOnly and (not messageJson or messageJson == '')) then
    return 4
end

local stockKey = 'seckill:stock:' .. voucherId
local orderKey = 'seckill:order:' .. voucherId
local stockType = redis.call('TYPE', stockKey).ok
if stockType == 'none' then return 1 end
if stockType ~= 'string' then return 4 end
local stock = redis.call('GET', stockKey)
if not stock or not stock:match('^-?%d+$') then return 4 end
if tonumber(stock) <= 0 then return 1 end
-- Match INCRBY's signed 64-bit integer format before any write.
if not stock:match('^[1-9]%d*$') or #stock > 19
        or (#stock == 19 and stock > '9223372036854775807') then
    return 4
end
local orderType = redis.call('TYPE', orderKey).ok
if orderType ~= 'none' and orderType ~= 'set' then return 4 end
if redis.call('SISMEMBER', orderKey, userId) == 1 then return 2 end

local now
if not benchmarkOnly then
    local pendingType = redis.call('TYPE', pendingKey).ok
    if pendingType ~= 'none' and pendingType ~= 'zset' then return 4 end
    if redis.call('ZCARD', pendingKey) >= maxPending then return 3 end
    redis.replicate_commands()
    local time = redis.call('TIME')
    now = time[1] * 1000 + math.floor(time[2] / 1000)
end

redis.call('INCRBY', stockKey, -1)
redis.call('SADD', orderKey, userId)
if now then redis.call('ZADD', pendingKey, now, messageJson) end
return 0
