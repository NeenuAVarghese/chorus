-- One agent's record contains its latest wait owner, lease deadline, one
-- possible reminder claim, and publication deadlines for unreported clients.
-- A conversation's value holds the deadline and the first publication
-- sequence. Zero marks a publication that arrived while a watch was running.
-- An unwatched entry records the first post without a watch and the exact
-- general entry it belongs to. An older server can leave the unwatched entry
-- behind on departure, and a recreated channel can reuse sequence numbers.
local key, events = KEYS[1], KEYS[2]
local op, lifetime, grace = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local retention, swarmRetention = ARGV[4], ARGV[5]
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local owner = redis.call('HGET', key, 'owner')
local expires = tonumber(redis.call('HGET', key, 'until')) or 0
local watching = expires > now
local first, second, third, expectedClaim = ARGV[6], ARGV[7], ARGV[8], ARGV[9]
local claim = redis.call('HGET', key, 'claim')
local signalClaim = claim and string.match(claim, '^signal:')

-- The announcement lasts as long as the swarm, so its claim must survive
-- watcher restarts and the shorter window for a missing watch.
local function retain()
    redis.call('PEXPIRE', key, signalClaim and swarmRetention or retention)
end

local function changed()
    retain()
    redis.call('PUBLISH', events, key)
    return 1
end

if op == 'start' then
    if watching then return 0 end
    redis.call('DEL', key)
    redis.call('HSET', key, 'owner', first, 'until', now + lifetime)
    if signalClaim then redis.call('HSET', key, 'claim', claim) end
    return changed()
end
if op == 'renew' then
    if not watching or owner ~= first then return 0 end
    redis.call('HSET', key, 'until', now + lifetime)
    retain()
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
    local entry = due .. ':' .. second
    local added = redis.call('HSETNX', key, first, entry)
    local unwatched = 'unwatched:' .. first
    if added == 1 then redis.call('HDEL', key, unwatched) end
    if not watching then
        local general = redis.call('HGET', key, first)
        local existing = redis.call('HGET', key, unwatched)
        if not existing or string.match(existing, '|(.+)$') ~= general then
            redis.call('HSET', key, unwatched, entry .. '|' .. general)
            added = 1
        end
    end
    if added == 0 then return 0 end
    redis.call('HSETNX', key, 'gap', third)
    return changed()
end
if op == 'forget' then
    if redis.call('DEL', key) == 0 then return 0 end
    return changed()
end
if op == 'leave' then
    local removed = redis.call('HDEL', key, first, 'unwatched:' .. first)
    if removed == 0 then return 0 end
    local fields = redis.call('HKEYS', key)
    for _, field in ipairs(fields) do
        if string.match(field, '^[@#]') then return changed() end
    end
    if not signalClaim then redis.call('HDEL', key, 'claim') end
    redis.call('HDEL', key, 'gap')
    return changed()
end
if op == 'claim' then
    if watching or (claim or '') ~= expectedClaim then return 0 end
    if first ~= '' then
        local entry = redis.call('HGET', key, first)
        if not entry or entry ~= second then return 0 end
        local target = string.match(first, '^unwatched:(.+)$')
        if string.match(entry, '|(.+)$') ~= redis.call('HGET', key, target) then
            return 0
        end
        local due = tonumber(string.match(entry, '^(%d+):'))
        if due > now then return 0 end
    end
    redis.call('HSET', key, 'claim', third)
    signalClaim = string.match(third, '^signal:')
    return changed()
end
if op == 'refused' then
    if claim ~= first then return 0 end
    redis.call('HDEL', key, 'claim')
    signalClaim = nil
    return changed()
end
return redis.error_reply('unknown watch operation')
