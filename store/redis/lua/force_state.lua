-- Atomic CAS state transition
--
-- KEYS[1]: hash key for state
-- ARGV[1]: expected generation
-- ARGV[2]: new state name ("closed" | "open" | "half-open")
-- ARGV[3]: num_buckets
--
-- Returns 1 on success, 0 on generation mismatch. Resets all stats for the new generation.

local key = KEYS[1]
local expected_gen = tonumber(ARGV[1])
local new_state = ARGV[2]
local num_buckets = tonumber(ARGV[3])

-- CAS validation
local current_gen = tonumber(redis.call('HGET', key, 'generation') or '0')
if current_gen ~= expected_gen then
    return 0
end

local time_result = redis.call('TIME')
local now = tonumber(time_result[1]) * 1000 + math.floor(tonumber(time_result[2]) / 1000)

-- Increment generation and set new state
local new_gen = current_gen + 1
redis.call('HMSET', key, 'generation', new_gen, 'state', new_state)

-- Hard reset of all counters for the fresh generation
redis.call('HMSET', key,
    'consec_succ', 0, 'consec_fail', 0, 'half_reqs', 0,
    'requests', 0, 'successes', 0, 'failures', 0, 'exclusions', 0,
    'age', 0, 'start', now)

for i = 0, num_buckets - 1 do
    redis.call('HSET', key, 'b'..i..'_req', 0)
    redis.call('HSET', key, 'b'..i..'_suc', 0)
    redis.call('HSET', key, 'b'..i..'_fail', 0)
    redis.call('HSET', key, 'b'..i..'_exc', 0)
end

if new_state == 'open' then
    redis.call('HSET', key, 'opened_at', now)
elseif new_state == 'closed' then
    redis.call('HSET', key, 'opened_at', 0)
end

return 1
