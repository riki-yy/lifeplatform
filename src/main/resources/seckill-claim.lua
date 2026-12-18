local key = KEYS[1]
local lease = tonumber(ARGV[1])
local batch = tonumber(ARGV[2])
redis.replicate_commands()
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local messages = redis.call('ZRANGEBYSCORE', key, '-inf', now, 'LIMIT', 0, batch)
for _, message in ipairs(messages) do
    redis.call('ZADD', key, 'XX', now + lease, message)
end
return messages
