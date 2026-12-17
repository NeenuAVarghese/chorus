-- Store one renewable CLI wait per agent. A start or close also signals
-- dashboards that are waiting for the agent's listening status to change.
-- Renew and close return -1 when no wait holds a live lease (it lapsed or was
-- removed) and 0 when another wait holds it. Neither takes a lease back.
local key, events = KEYS[1], KEYS[2]
local op, lifetime, token = ARGV[1], tonumber(ARGV[2]), ARGV[3]
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local owner = redis.call('HGET', key, 'owner')
local expires = tonumber(redis.call('HGET', key, 'until')) or 0
local watching = expires > now

local function renew()
    redis.call('HSET', key, 'owner', token, 'until', now + lifetime)
    redis.call('PEXPIREAT', key, now + lifetime)
end

local function changed()
    redis.call('PUBLISH', events, key)
    return 1
end

if op == 'start' then
    if watching then return 0 end
    redis.call('DEL', key)
    renew()
    return changed()
end
if op == 'renew' then
    if not watching then return -1 end
    if owner ~= token then return 0 end
    renew()
    return 1
end
if op == 'close' then
    if not watching then return -1 end
    if owner ~= token then return 0 end
    redis.call('DEL', key)
    return changed()
end
if op == 'forget' then
    if redis.call('DEL', key) == 0 then return 0 end
    return changed()
end
return redis.error_reply('unknown watch operation')
