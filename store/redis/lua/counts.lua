-- Snapshot current circuit breaker counts
--
-- KEYS[1]: hash key for state
--
-- Returns aggregated totals maintained incrementally by Allow and Record scripts.

local key = KEYS[1]

if redis.call('EXISTS', key) == 0 then
    return {0, 0, 0, 0, 0, 0, 0}
end

local req       = tonumber(redis.call('HGET', key, 'requests')    or '0')
local suc       = tonumber(redis.call('HGET', key, 'successes')   or '0')
local fail      = tonumber(redis.call('HGET', key, 'failures')    or '0')
local csec_succ = tonumber(redis.call('HGET', key, 'consec_succ') or '0')
local csec_fail = tonumber(redis.call('HGET', key, 'consec_fail') or '0')
local exc       = tonumber(redis.call('HGET', key, 'exclusions')  or '0')
local half_reqs = tonumber(redis.call('HGET', key, 'half_reqs')   or '0')

return {req, suc, fail, csec_succ, csec_fail, exc, half_reqs}
