-- Distributed Circuit Breaker: Gatekeeping & Sliding Window Logic
--
-- KEYS[1]: hash key for the circuit breaker state
-- ARGV[1]: timeout (ms) for the Open state
-- ARGV[2]: max_requests allowed in HalfOpen state
-- ARGV[3]: interval (ms) - deprecated, kept for API compatibility
-- ARGV[4]: num_buckets for the sliding window
-- ARGV[5]: bucket_period (ms) per bucket
--
-- Returns: {allowed (0|1|2), generation, current_state_int, prev_state_int}

local key = KEYS[1]
local timeout = tonumber(ARGV[1])
local max_requests = tonumber(ARGV[2])
local num_buckets = tonumber(ARGV[4])
local bucket_period = tonumber(ARGV[5])

-- Get current server time in milliseconds
local time_result = redis.call('TIME')
local now = tonumber(time_result[1]) * 1000 + math.floor(tonumber(time_result[2]) / 1000)

-- Fetch current state and generation
local state = redis.call('HGET', key, 'state')
if not state then state = 'closed' else state = tostring(state) end
local prev_state = state
local generation = tonumber(redis.call('HGET', key, 'generation') or '0')

local function state_to_int(s)
    if s == 'closed' then return 0 end
    if s == 'half-open' then return 1 end
    if s == 'open' then return 2 end
    return 0
end

-- Initialize the state hash if it doesn't exist
local function ensure_initialized()
    if redis.call('EXISTS', key) == 1 then return end
    for i = 0, num_buckets - 1 do
        redis.call('HSET', key, 'b'..i..'_req', 0)
        redis.call('HSET', key, 'b'..i..'_suc', 0)
        redis.call('HSET', key, 'b'..i..'_fail', 0)
        redis.call('HSET', key, 'b'..i..'_exc', 0)
    end
    redis.call('HMSET', key,
        'state', 'closed',
        'generation', 0,
        'start', now,
        'age', 0,
        'requests', 0,
        'successes', 0,
        'failures', 0,
        'exclusions', 0,
        'consec_succ', 0,
        'consec_fail', 0,
        'half_reqs', 0)
end

-- Lazy Rotation: Advance the window and subtract expired bucket counts from totals
local function advance_to_age(target_age)
    local stored_age = tonumber(redis.call('HGET', key, 'age') or '0')
    if target_age <= stored_age then return end

    local diff = target_age - stored_age

    if diff >= num_buckets then
        -- Full window expired: Reset all buckets and totals
        for i = 0, num_buckets - 1 do
            redis.call('HSET', key, 'b'..i..'_req', 0)
            redis.call('HSET', key, 'b'..i..'_suc', 0)
            redis.call('HSET', key, 'b'..i..'_fail', 0)
            redis.call('HSET', key, 'b'..i..'_exc', 0)
        end
        redis.call('HMSET', key, 'requests', 0, 'successes', 0, 'failures', 0, 'exclusions', 0)
    else
        -- Subtract expired buckets from totals lazily
        for step = stored_age + 1, target_age do
            local idx = step % num_buckets
            local b_req  = tonumber(redis.call('HGET', key, 'b'..idx..'_req')  or '0')
            local b_suc  = tonumber(redis.call('HGET', key, 'b'..idx..'_suc')  or '0')
            local b_fail = tonumber(redis.call('HGET', key, 'b'..idx..'_fail') or '0')
            local b_exc  = tonumber(redis.call('HGET', key, 'b'..idx..'_exc')  or '0')

            if b_req > 0 then
                redis.call('HSET', key, 'requests', math.max(0, tonumber(redis.call('HGET', key, 'requests') or '0') - b_req))
            end
            if b_suc > 0 then
                redis.call('HSET', key, 'successes', math.max(0, tonumber(redis.call('HGET', key, 'successes') or '0') - b_suc))
            end
            if b_fail > 0 then
                redis.call('HSET', key, 'failures', math.max(0, tonumber(redis.call('HGET', key, 'failures') or '0') - b_fail))
            end
            if b_exc > 0 then
                redis.call('HSET', key, 'exclusions', math.max(0, tonumber(redis.call('HGET', key, 'exclusions') or '0') - b_exc))
            end

            redis.call('HSET', key, 'b'..idx..'_req', 0)
            redis.call('HSET', key, 'b'..idx..'_suc', 0)
            redis.call('HSET', key, 'b'..idx..'_fail', 0)
            redis.call('HSET', key, 'b'..idx..'_exc', 0)
        end
    end
    redis.call('HSET', key, 'age', target_age)
end

-- Reset totals and buckets for a new generation/state transition
local function reset_for_new_generation()
    for i = 0, num_buckets - 1 do
        redis.call('HSET', key, 'b'..i..'_req', 0)
        redis.call('HSET', key, 'b'..i..'_suc', 0)
        redis.call('HSET', key, 'b'..i..'_fail', 0)
        redis.call('HSET', key, 'b'..i..'_exc', 0)
    end
    redis.call('HMSET', key,
        'requests', 0, 'successes', 0, 'failures', 0, 'exclusions', 0,
        'consec_succ', 0, 'consec_fail', 0, 'start', now, 'age', 0)
end

-- Main Logic
if state == 'closed' then
    ensure_initialized()
    local start_time = tonumber(redis.call('HGET', key, 'start') or '0')
    local current_age = 0
    if start_time > 0 and bucket_period > 0 then
        current_age = math.floor((now - start_time) / bucket_period)
        if current_age < 0 then current_age = 0 end
    end

    advance_to_age(current_age)
    local bucket = current_age % num_buckets
    redis.call('HINCRBY', key, 'b'..bucket..'_req', 1)
    redis.call('HINCRBY', key, 'requests', 1)

    return {1, generation, state_to_int('closed'), state_to_int(state)}

elseif state == 'open' then
    local opened_at = tonumber(redis.call('HGET', key, 'opened_at') or '0')
    if opened_at > 0 and now - opened_at >= timeout then
        -- Cooling period expired: transition to HalfOpen
        generation = generation + 1
        redis.call('HMSET', key, 'state', 'half-open', 'generation', generation, 'half_reqs', 1, 'last_activity', now)
        reset_for_new_generation()
        return {1, generation, state_to_int('half-open'), state_to_int('open')}
    end
    return {0, generation, state_to_int('open'), state_to_int('open')}

elseif state == 'half-open' then
    local half_reqs = tonumber(redis.call('HGET', key, 'half_reqs') or '0')
    if half_reqs >= max_requests then
        local last_activity = tonumber(redis.call('HGET', key, 'last_activity') or '0')
        if last_activity > 0 and now - last_activity >= timeout then
            -- Rescue mechanism for stuck HalfOpen states
            redis.call('HSET', key, 'last_activity', now)
            redis.call('HINCRBY', key, 'half_reqs', 1)
            return {1, generation, state_to_int('half-open'), state_to_int('half-open')}
        end
        return {2, generation, state_to_int('half-open'), state_to_int('half-open')}
    end

    redis.call('HINCRBY', key, 'half_reqs', 1)
    redis.call('HSET', key, 'last_activity', now)
    return {1, generation, state_to_int('half-open'), state_to_int('half-open')}
end

-- Fallback to closed state for unknown data
redis.call('HSET', key, 'state', 'closed')
return {1, generation, state_to_int('closed'), state_to_int(state)}
