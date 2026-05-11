package redis

import (
	"context"
	_ "embed"
	"fmt"
	"strconv"

	"github.com/distbreak/distbreak"
	"github.com/redis/go-redis/v9"
)

//go:embed lua/allow.lua
var allowScript string

//go:embed lua/record.lua
var recordScript string

//go:embed lua/counts.lua
var countsScript string

//go:embed lua/force_state.lua
var forceStateScript string

// Store implements the distbreak.Store interface using Redis + Lua scripts.
type Store struct {
	client redis.Cmdable

	timeout          int64 // ms
	maxRequests      int64
	interval         int64 // ms
	numBuckets       int64
	bucketPeriod     int64 // ms
	failureThreshold int64
	keyPrefix        string
}

// Option configures a Store.
type Option func(*Store)

// WithKeyPrefix sets a custom Redis key prefix (default "cb:").
func WithKeyPrefix(prefix string) Option {
	return func(rs *Store) {
		rs.keyPrefix = prefix
	}
}

// NewStore creates a new Redis-based circuit breaker store.
func NewStore(client redis.Cmdable, st distbreak.Settings, opts ...Option) *Store {
	st = st.WithDefaults()

	bucketPeriod := st.BucketPeriod.Milliseconds()
	numBuckets := int64(st.NumBuckets())

	rs := &Store{
		client:           client,
		timeout:          st.Timeout.Milliseconds(),
		maxRequests:      int64(st.MaxRequests),
		interval:         st.Interval.Milliseconds(),
		numBuckets:       numBuckets,
		bucketPeriod:     bucketPeriod,
		failureThreshold: int64(st.FailureThreshold),
		keyPrefix:        "cb:",
	}

	for _, opt := range opts {
		opt(rs)
	}

	return rs
}

func (rs *Store) buildKey(name string) string {
	return rs.keyPrefix + name
}

// Allow checks whether the request should be allowed through.
func (rs *Store) Allow(ctx context.Context, name string) (distbreak.AllowResult, error) {
	key := rs.buildKey(name)

	result, err := rs.client.Eval(ctx, allowScript,
		[]string{key},
		rs.timeout,
		rs.maxRequests,
		rs.interval,
		rs.numBuckets,
		rs.bucketPeriod,
	).Result()

	if err != nil {
		return distbreak.AllowResult{}, fmt.Errorf("redis eval allow script: %w", err)
	}

	// Lua returns a table: {allowed, generation, current_state, prev_state}
	values, ok := result.([]interface{})
	if !ok || len(values) < 4 {
		return distbreak.AllowResult{}, fmt.Errorf("unexpected allow script result: %T", result)
	}

	allowedInt, _ := values[0].(int64)
	generation, _ := values[1].(int64)
	currentStateInt, _ := values[2].(int64)
	prevStateInt, _ := values[3].(int64)

	ar := distbreak.AllowResult{
		Allowed:    allowedInt == 1,
		Generation: uint64(generation),
		State:      intToState(int(currentStateInt)),
		PrevState:  intToState(int(prevStateInt)),
	}

	if !ar.Allowed {
		if allowedInt == 0 {
			return ar, distbreak.ErrOpenState
		}
		if allowedInt == 2 {
			return ar, distbreak.ErrTooManyRequests
		}
		return ar, fmt.Errorf("unexpected allow result code: %d", allowedInt)
	}

	return ar, nil
}

// RecordSuccess records a successful request outcome.
func (rs *Store) RecordSuccess(ctx context.Context, name string, generation uint64) (distbreak.RecordResult, error) {
	return rs.record(ctx, name, generation, "success")
}

// RecordFailure records a failed request outcome.
func (rs *Store) RecordFailure(ctx context.Context, name string, generation uint64) (distbreak.RecordResult, error) {
	return rs.record(ctx, name, generation, "failure")
}

// RecordExclusion records an excluded request.
func (rs *Store) RecordExclusion(ctx context.Context, name string, generation uint64) error {
	_, err := rs.record(ctx, name, generation, "exclusion")
	return err
}

func (rs *Store) record(ctx context.Context, name string, generation uint64, recordType string) (distbreak.RecordResult, error) {
	key := rs.buildKey(name)

	result, err := rs.client.Eval(ctx, recordScript,
		[]string{key},
		generation,
		recordType,
		rs.numBuckets,
		rs.bucketPeriod,
	).Result()

	if err != nil {
		return distbreak.RecordResult{}, fmt.Errorf("redis eval record script: %w", err)
	}

	values, ok := result.([]interface{})
	if !ok || len(values) < 8 {
		return distbreak.RecordResult{}, fmt.Errorf("unexpected record script result: %T", result)
	}

	appliedInt, _ := values[0].(int64)
	req, _ := values[1].(int64)
	suc, _ := values[2].(int64)
	fail, _ := values[3].(int64)
	exc, _ := values[4].(int64)
	csecSucc, _ := values[5].(int64)
	csecFail, _ := values[6].(int64)
	halfReqs, _ := values[7].(int64)

	return distbreak.RecordResult{
		Applied: appliedInt == 1,
		Counts: distbreak.Counts{
			Requests:             uint32(req),
			TotalSuccesses:       uint32(suc),
			TotalFailures:        uint32(fail),
			TotalExclusions:      uint32(exc),
			ConsecutiveSuccesses: uint32(csecSucc),
			ConsecutiveFailures:  uint32(csecFail),
			HalfOpenRequests:     uint32(halfReqs),
		},
	}, nil
}

// GetCounts returns a snapshot of the current rolling window counts.
func (rs *Store) GetCounts(ctx context.Context, name string) (distbreak.Counts, error) {
	key := rs.buildKey(name)

	result, err := rs.client.Eval(ctx, countsScript,
		[]string{key},
		rs.numBuckets,
	).Result()

	if err != nil {
		return distbreak.Counts{}, fmt.Errorf("redis eval counts script: %w", err)
	}

	values, ok := result.([]interface{})
	if !ok || len(values) < 7 {
		return distbreak.Counts{}, fmt.Errorf("unexpected counts script result: %T", result)
	}

	req, _ := values[0].(int64)
	suc, _ := values[1].(int64)
	fail, _ := values[2].(int64)
	csecSucc, _ := values[3].(int64)
	csecFail, _ := values[4].(int64)
	exc, _ := values[5].(int64)
	halfReqs, _ := values[6].(int64)

	return distbreak.Counts{
		Requests:             uint32(req),
		TotalSuccesses:       uint32(suc),
		TotalFailures:        uint32(fail),
		ConsecutiveSuccesses: uint32(csecSucc),
		ConsecutiveFailures:  uint32(csecFail),
		TotalExclusions:      uint32(exc),
		HalfOpenRequests:     uint32(halfReqs),
	}, nil
}

// SetState performs a CAS state change.
func (rs *Store) SetState(ctx context.Context, name string, state distbreak.State, expectedGeneration uint64) (bool, error) {
	key := rs.buildKey(name)

	result, err := rs.client.Eval(ctx, forceStateScript,
		[]string{key},
		expectedGeneration,
		stateToString(state),
		rs.numBuckets,
	).Result()

	if err != nil {
		return false, fmt.Errorf("redis eval force_state script: %w", err)
	}

	changed, ok := result.(int64)
	if !ok {
		return false, fmt.Errorf("unexpected force_state result type: %T", result)
	}

	return changed == 1, nil
}

// GetState queries the current circuit breaker state and generation.
func (rs *Store) GetState(ctx context.Context, name string) (distbreak.State, uint64, error) {
	key := rs.buildKey(name)
	vals, err := rs.client.HMGet(ctx, key, "state", "generation").Result()
	if err != nil {
		return distbreak.StateClosed, 0, fmt.Errorf("redis hmget state: %w", err)
	}

	stateStr, _ := vals[0].(string)
	if stateStr == "" {
		return distbreak.StateClosed, 0, nil
	}

	state, parseErr := parseState(stateStr)
	if parseErr != nil {
		return distbreak.StateClosed, 0, parseErr
	}

	var generation uint64
	if genStr, ok := vals[1].(string); ok && genStr != "" {
		if g, err := strconv.ParseUint(genStr, 10, 64); err == nil {
			generation = g
		}
	}

	return state, generation, nil
}

// Reset deletes all circuit breaker state.
func (rs *Store) Reset(ctx context.Context, name string) error {
	key := rs.buildKey(name)
	_, err := rs.client.Del(ctx, key).Result()
	if err != nil {
		return fmt.Errorf("redis del: %w", err)
	}
	return nil
}

func intToState(i int) distbreak.State {
	switch i {
	case 0:
		return distbreak.StateClosed
	case 1:
		return distbreak.StateHalfOpen
	case 2:
		return distbreak.StateOpen
	default:
		return distbreak.StateClosed
	}
}

func stateToString(s distbreak.State) string {
	switch s {
	case distbreak.StateClosed:
		return "closed"
	case distbreak.StateHalfOpen:
		return "half-open"
	case distbreak.StateOpen:
		return "open"
	default:
		return "closed"
	}
}

func parseState(s string) (distbreak.State, error) {
	switch s {
	case "closed":
		return distbreak.StateClosed, nil
	case "open":
		return distbreak.StateOpen, nil
	case "half-open":
		return distbreak.StateHalfOpen, nil
	default:
		return distbreak.StateClosed, fmt.Errorf("unknown state: %s", s)
	}
}
