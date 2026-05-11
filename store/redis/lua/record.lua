-- Record request outcomes with Generation (CAS) validation
--
-- KEYS[1]: hash key for state
-- ARGV[1]: expected generation (CAS token from Allow)
-- ARGV[2]: record type ("success" | "failure" | "exclusion")
-- ARGV[3]: num_buckets
-- ARGV[4]: bucket_period (ms)
--
-- Returns: {applied (0|1), requests, successes, failures, exclusions,
--           consec_succ, consec_fail, half_reqs}

local key = KEYS[1]
local expected_gen = tonumber(ARGV[1])
local record_type = ARGV[2]
local num_buckets = tonumber(ARGV[3])
local bucket_period = tonumber(ARGV[4])

local time_result = redis.call('TIME')
local now = tonumber(time_result[1]) * 1000 + math.floor(tonumber(time_result[2]) / 1000)

-- Helper: return {1, <all counters>}
local function applied_result()
    return {
        1,
        tonumber(redis.call('HGET', key, 'requests')    or '0'),
        tonumber(redis.call('HGET', key, 'successes')   or '0'),
        tonumber(redis.call('HGET', key, 'failures')    or '0'),
        tonumber(redis.call('HGET', key, 'exclusions')  or '0'),
        tonumber(redis.call('HGET', key, 'consec_succ') or '0'),
        tonumber(redis.call('HGET', key, 'consec_fail') or '0'),
        tonumber(redis.call('HGET', key, 'half_reqs')   or '0')
    }
end

-- CAS Validation: Reject if state has transitioned since Allow()
local current_gen = tonumber(redis.call('HGET', key, 'generation') or '0')
if current_gen ~= expected_gen then
    return {0, 0, 0, 0, 0, 0, 0, 0}
end

local state = redis.call('HGET', key, 'state')
if not state then return {0, 0, 0, 0, 0, 0, 0, 0} end
state = tostring(state)

-- Determine current bucket (no rotation here to avoid write collisions)
local function current_bucket()
    if num_buckets <= 1 then return 0 end
    local start_time = tonumber(redis.call('HGET', key, 'start') or '0')
    if start_time == 0 then return 0 end
    local age = math.floor((now - start_time) / bucket_period)
    if age < 0 then age = 0 end
    return age % num_buckets
end

local bucket = current_bucket()

if record_type == 'success' then
    redis.call('HINCRBY', key, 'b'..bucket..'_suc', 1)
    redis.call('HINCRBY', key, 'successes', 1)
    redis.call('HINCRBY', key, 'consec_succ', 1)
    redis.call('HSET', key, 'consec_fail', 0)

elseif record_type == 'failure' then
    redis.call('HINCRBY', key, 'b'..bucket..'_fail', 1)
    redis.call('HINCRBY', key, 'failures', 1)
    redis.call('HINCRBY', key, 'consec_fail', 1)
    redis.call('HSET', key, 'consec_succ', 0)

elseif record_type == 'exclusion' then
    redis.call('HINCRBY', key, 'b'..bucket..'_exc', 1)
    redis.call('HINCRBY', key, 'exclusions', 1)

end

return applied_result()
