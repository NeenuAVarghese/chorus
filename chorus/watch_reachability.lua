-- One agent's record contains its latest wait owner, lease deadline, one
-- possible reminder claim, and each conversation that still needs a watch.
-- A conversation's value holds the deadline and the first publication
-- sequence. Zero defers the deadline until the current wait ends or expires.
-- An unwatched entry gives programs without reported status a deadline only
-- when work arrived without a watch.
local key, events = KEYS[1], KEYS[2]
local op, lifetime, grace, retention = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3]), ARGV[4]
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local owner = redis.call('HGET', key, 'owner')
local expires = tonumber(redis.call('HGET', key, 'until')) or 0
local watching = expires > now
local first, second, third = ARGV[5], ARGV[6], ARGV[7]

local function changed()
    redis.call('PEXPIRE', key, retention)
    redis.call('PUBLISH', events, key)
    return 1
end

if op == 'start' then
    if watching then return 0 end
    redis.call('DEL', key)
    redis.call('HSET', key, 'owner', first, 'until', now + lifetime)
    return changed()
end
if op == 'renew' then
    if not watching or owner ~= first then return 0 end
    redis.call('HSET', key, 'until', now + lifetime)
    redis.call('PEXPIRE', key, retention)
    return 1
end
if op == 'close' then
    if not watching or owner ~= first then return 0 end
    redis.call('HSET', key, 'until', now)
    return changed()
end
if op == 'address' then
    local due = now + grace
    if watching then due = 0 end
    local added = redis.call('HSETNX', key, first, due .. ':' .. second)
    local unwatched = 'unwatched:' .. first
    if added == 1 then redis.call('HDEL', key, unwatched) end
    if not watching then
        added = added + redis.call('HSETNX', key, unwatched, due .. ':' .. second)
    end
    if added == 0 then return 0 end
    redis.call('HSETNX', key, 'gap', third)
    return changed()
end
if op == 'signal' then
    if not owner or owner ~= first or watching then return 0 end
    local left = redis.call('HGET', key, 'left:' .. second)
    if left and tonumber(third) <= tonumber(left) then return 0 end
    if redis.call('HSETNX', key, second, (expires + grace) .. ':' .. third) == 0 then return 0 end
    redis.call('HSETNX', key, 'gap', first)
    return changed()
end
if op == 'forget' then
    if redis.call('DEL', key) == 0 then return 0 end
    return changed()
end
if op == 'leave' then
    local removed = redis.call('HDEL', key, first, 'unwatched:' .. first)
    if owner then redis.call('HSET', key, 'left:' .. first, second) end
    if removed == 0 and not owner then return 0 end
    local fields = redis.call('HKEYS', key)
    for _, field in ipairs(fields) do
        if string.match(field, '^[@#]') then return changed() end
    end
    redis.call('HDEL', key, 'claim', 'gap')
    return changed()
end
if op == 'claim' then
    if watching or redis.call('HEXISTS', key, 'claim') == 1 then return 0 end
    local entry = redis.call('HGET', key, first)
    if not entry or entry ~= second then return 0 end
    local target = string.match(first, '^unwatched:(.+)$')
    if target then
        local general = redis.call('HGET', key, target)
        if not general or tonumber(string.match(entry, ':(%d+)$')) <
            tonumber(string.match(general, ':(%d+)$')) then return 0 end
    end
    local due = tonumber(string.match(entry, '^(%d+):'))
    if due == 0 then due = expires + grace end
    if due > now then return 0 end
    redis.call('HSET', key, 'claim', third)
    return changed()
end
if op == 'refused' then
    if redis.call('HGET', key, 'claim') ~= first then return 0 end
    redis.call('HDEL', key, 'claim')
    return changed()
end
return redis.error_reply('unknown watch operation')
