package redis

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/distbreak/distbreak"
	"github.com/redis/go-redis/v9"
)

func getRedisConfig() (string, string) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	pass := os.Getenv("REDIS_PASSWORD")
	if pass == "" {
		pass = "123456"
	}
	return addr, pass
}

func newTestClient(t *testing.T) *redis.Client {
	t.Helper()
	addr, pass := getRedisConfig()
	rdb := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: pass,
	})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("Redis connection failed (addr=%s): %v", addr, err)
	}
	return rdb
}

func newTestStore(t *testing.T, st distbreak.Settings) (*Store, string) {
	t.Helper()
	rdb := newTestClient(t)
	store := NewStore(rdb, st)

	name := fmt.Sprintf("test:%s:%d", t.Name(), time.Now().UnixNano())

	t.Cleanup(func() {
		ctx := context.Background()
		rdb.Del(ctx, store.buildKey(name))
		rdb.Close()
	})

	return store, name
}

// ==================== Basic connectivity ====================

func TestRedisConnection(t *testing.T) {
	rdb := newTestClient(t)
	defer rdb.Close()

	pong, err := rdb.Ping(context.Background()).Result()
	if err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if pong != "PONG" {
		t.Errorf("expected PONG, got %s", pong)
	}
	t.Log("Redis connection OK")
}

// ==================== Allow tests ====================

func TestAllowClosedState(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-allow-closed",
		FailureThreshold: 5,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()

	ar, err := store.Allow(ctx, name)
	if err != nil {
		t.Fatalf("Allow failed: %v", err)
	}
	if !ar.Allowed {
		t.Error("Closed state should allow requests")
	}
	if ar.State != distbreak.StateClosed {
		t.Errorf("expected state=closed, got %v", ar.State)
	}

	// Multiple requests should all be allowed
	for i := 0; i < 10; i++ {
		ar, err := store.Allow(ctx, name)
		if err != nil {
			t.Fatalf("Allow %d failed: %v", i+1, err)
		}
		if !ar.Allowed {
			t.Errorf("Closed state request %d should be allowed", i+1)
		}
	}
}

func TestAllowOpenState(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-allow-open",
		FailureThreshold: 3,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	key := store.buildKey(name)
	ctx := context.Background()

	// Manually set Open state
	rdb := store.client.(*redis.Client)
	redisTime, _ := rdb.Time(ctx).Result()
	rdb.HSet(ctx, key, "state", "open")
	rdb.HSet(ctx, key, "opened_at", redisTime.UnixMilli())
	rdb.HSet(ctx, key, "generation", 0)

	ar, err := store.Allow(ctx, name)
	if ar.Allowed {
		t.Error("Open state should reject requests")
	}
	if !errors.Is(err, distbreak.ErrOpenState) {
		t.Errorf("expected ErrOpenState, got err=%v", err)
	}
}

func TestAllowOpenToHalfOpen(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-open-to-halfopen",
		FailureThreshold: 3,
		Timeout:          2 * time.Second,
	}
	store, name := newTestStore(t, st)
	key := store.buildKey(name)
	ctx := context.Background()

	rdb := store.client.(*redis.Client)
	redisTime, _ := rdb.Time(ctx).Result()
	openedAt := redisTime.UnixMilli() - 10000
	rdb.HSet(ctx, key, "state", "open")
	rdb.HSet(ctx, key, "opened_at", openedAt)
	rdb.HSet(ctx, key, "generation", 0)

	ar, err := store.Allow(ctx, name)
	if err != nil {
		t.Fatalf("Allow failed: %v", err)
	}
	if !ar.Allowed {
		t.Error("After timeout, request should be allowed (HalfOpen)")
	}
	if ar.State != distbreak.StateHalfOpen {
		t.Errorf("expected state=half-open, got %v", ar.State)
	}
	if ar.PrevState != distbreak.StateOpen {
		t.Errorf("expected prev_state=open, got %v", ar.PrevState)
	}

	// Verify generation was incremented
	if ar.Generation == 0 {
		t.Error("generation should have been incremented on Open->HalfOpen")
	}

	// Verify state in Redis
	state, _, _ := store.GetState(ctx, name)
	if state != distbreak.StateHalfOpen {
		t.Errorf("expected state=HalfOpen in Redis, got %v", state)
	}
}

func TestAllowHalfOpenMaxRequests(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-halfopen-max",
		MaxRequests:      2,
		FailureThreshold: 3,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	key := store.buildKey(name)
	ctx := context.Background()

	rdb := store.client.(*redis.Client)
	rdb.HSet(ctx, key, "state", "half-open")
	rdb.HSet(ctx, key, "half_reqs", 0)
	rdb.HSet(ctx, key, "generation", 0)

	// First 2 should be allowed
	for i := 0; i < 2; i++ {
		ar, err := store.Allow(ctx, name)
		if err != nil {
			t.Fatalf("Allow %d failed: %v", i+1, err)
		}
		if !ar.Allowed {
			t.Errorf("HalfOpen request %d should be allowed", i+1)
		}
	}

	// Third should be rejected
	ar, err := store.Allow(ctx, name)
	if ar.Allowed {
		t.Error("Exceeding MaxRequests should reject")
	}
	if !errors.Is(err, distbreak.ErrTooManyRequests) {
		t.Errorf("expected ErrTooManyRequests, got err=%v", err)
	}
}

// ==================== Record tests ====================

func TestRecordSuccess(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-record-success",
		FailureThreshold: 5,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()

	ar, _ := store.Allow(ctx, name)

	rr, err := store.RecordSuccess(ctx, name, ar.Generation)
	if err != nil {
		t.Fatalf("RecordSuccess failed: %v", err)
	}
	if !rr.Applied {
		t.Error("RecordSuccess should be applied")
	}
}

func TestRecordFailure(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-record-failure",
		FailureThreshold: 5,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()

	ar, _ := store.Allow(ctx, name)

	rr, err := store.RecordFailure(ctx, name, ar.Generation)
	if err != nil {
		t.Fatalf("RecordFailure failed: %v", err)
	}
	if !rr.Applied {
		t.Error("RecordFailure should be applied")
	}
	if rr.Counts.ConsecutiveFailures != 1 {
		t.Errorf("expected consec_failures=1, got %d", rr.Counts.ConsecutiveFailures)
	}
}

func TestRecordStaleGeneration(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-record-stale",
		FailureThreshold: 5,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()

	// Use a wrong generation
	rr, err := store.RecordSuccess(ctx, name, 999)
	if err != nil {
		t.Fatalf("RecordSuccess failed: %v", err)
	}
	if rr.Applied {
		t.Error("Stale generation should not be applied")
	}
}

func TestRecordExclusion(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-record-exclusion",
		FailureThreshold: 5,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()

	ar, _ := store.Allow(ctx, name)

	err := store.RecordExclusion(ctx, name, ar.Generation)
	if err != nil {
		t.Fatalf("RecordExclusion failed: %v", err)
	}

	counts, _ := store.GetCounts(ctx, name)
	if counts.TotalExclusions != 1 {
		t.Errorf("expected exclusions=1, got %d", counts.TotalExclusions)
	}
}

// ==================== SetState tests ====================

func TestSetStateCAS(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-set-state",
		FailureThreshold: 5,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()

	ar, _ := store.Allow(ctx, name)

	// Correct generation should succeed
	ok, err := store.SetState(ctx, name, distbreak.StateOpen, ar.Generation)
	if err != nil {
		t.Fatalf("SetState failed: %v", err)
	}
	if !ok {
		t.Error("SetState with correct generation should succeed")
	}

	state, _, _ := store.GetState(ctx, name)
	if state != distbreak.StateOpen {
		t.Errorf("expected state=open, got %v", state)
	}

	// Old generation should fail
	ok, err = store.SetState(ctx, name, distbreak.StateClosed, ar.Generation)
	if err != nil {
		t.Fatalf("SetState failed: %v", err)
	}
	if ok {
		t.Error("SetState with stale generation should fail")
	}
}

// ==================== GetCounts tests ====================

func TestGetCounts(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-get-counts",
		FailureThreshold: 5,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()

	ar, _ := store.Allow(ctx, name)
	store.RecordSuccess(ctx, name, ar.Generation)

	ar, _ = store.Allow(ctx, name)
	store.RecordFailure(ctx, name, ar.Generation)

	counts, err := store.GetCounts(ctx, name)
	if err != nil {
		t.Fatalf("GetCounts failed: %v", err)
	}

	if counts.Requests != 2 {
		t.Errorf("expected requests=2, got %d", counts.Requests)
	}
	if counts.TotalSuccesses != 1 {
		t.Errorf("expected successes=1, got %d", counts.TotalSuccesses)
	}
	if counts.TotalFailures != 1 {
		t.Errorf("expected failures=1, got %d", counts.TotalFailures)
	}
}

// ==================== Full state machine test ====================

func TestFullStateMachine(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-full-state-machine",
		FailureThreshold: 3,
		MaxRequests:      2,
		Timeout:          2 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()
	key := store.buildKey(name)
	rdb := store.client.(*redis.Client)

	t.Log("=== Phase 1: Closed state, allow requests ===")
	for i := 0; i < 5; i++ {
		ar, err := store.Allow(ctx, name)
		if err != nil {
			t.Fatalf("Allow failed: %v", err)
		}
		if !ar.Allowed {
			t.Fatal("Closed state should allow")
		}
		store.RecordSuccess(ctx, name, ar.Generation)
	}

	state, _, _ := store.GetState(ctx, name)
	if state != distbreak.StateClosed {
		t.Fatalf("expected Closed, got %v", state)
	}

	t.Log("=== Phase 2: Trigger trip via SetState ===")
	ar, _ := store.Allow(ctx, name)
	store.RecordFailure(ctx, name, ar.Generation)
	ar, _ = store.Allow(ctx, name)
	store.RecordFailure(ctx, name, ar.Generation)
	ar, _ = store.Allow(ctx, name)
	rr, _ := store.RecordFailure(ctx, name, ar.Generation)

	counts, _ := store.GetCounts(ctx, name)
	t.Logf("Counts after 3 failures: %+v", counts)

	// Use SetState to trip (simulating what Go callback would do)
	ok, _ := store.SetState(ctx, name, distbreak.StateOpen, ar.Generation)
	if !ok {
		t.Fatal("SetState should succeed")
	}

	state, _, _ = store.GetState(ctx, name)
	if state != distbreak.StateOpen {
		t.Fatalf("expected Open, got %v", state)
	}

	t.Log("=== Phase 3: Open rejects ===")
	ar, err := store.Allow(ctx, name)
	if ar.Allowed {
		t.Fatal("Open state should reject")
	}
	if !errors.Is(err, distbreak.ErrOpenState) {
		t.Fatalf("expected ErrOpenState, got %v", err)
	}

	t.Log("=== Phase 4: Open -> HalfOpen after timeout ===")
	redisTime, _ := rdb.Time(ctx).Result()
	rdb.HSet(ctx, key, "opened_at", redisTime.UnixMilli()-10000)

	ar, err = store.Allow(ctx, name)
	if err != nil {
		t.Fatalf("Allow after timeout failed: %v", err)
	}
	if !ar.Allowed {
		t.Fatal("After timeout, should allow (HalfOpen)")
	}
	if ar.State != distbreak.StateHalfOpen {
		t.Fatalf("expected HalfOpen, got %v", ar.State)
	}

	t.Log("=== Phase 5: HalfOpen success -> Closed ===")
	rr, _ = store.RecordSuccess(ctx, name, ar.Generation)
	t.Logf("After first success: consec_succ=%d", rr.Counts.ConsecutiveSuccesses)

	ar2, _ := store.Allow(ctx, name)
	rr, _ = store.RecordSuccess(ctx, name, ar2.Generation)
	t.Logf("After second success: consec_succ=%d", rr.Counts.ConsecutiveSuccesses)

	// With MaxRequests=2, 2 consecutive successes -> Closed
	ok, _ = store.SetState(ctx, name, distbreak.StateClosed, ar2.Generation)
	if !ok {
		t.Fatal("SetState Closed should succeed")
	}

	state, _, _ = store.GetState(ctx, name)
	if state != distbreak.StateClosed {
		t.Fatalf("expected Closed, got %v", state)
	}
}

// ==================== Sliding window tests ====================

func TestSlidingWindowBuckets(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-sliding-window",
		FailureThreshold: 100,
		Interval:         10 * time.Second,
		BucketPeriod:     2 * time.Second,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()

	// Should use 5 buckets
	if store.numBuckets != 5 {
		t.Fatalf("expected 5 buckets, got %d", store.numBuckets)
	}

	// First allow initializes buckets
	ar, err := store.Allow(ctx, name)
	if err != nil {
		t.Fatalf("Allow failed: %v", err)
	}
	if !ar.Allowed {
		t.Fatal("should be allowed")
	}

	// Record some operations
	store.RecordSuccess(ctx, name, ar.Generation)
	ar, _ = store.Allow(ctx, name)
	store.RecordFailure(ctx, name, ar.Generation)

	counts, _ := store.GetCounts(ctx, name)
	if counts.Requests != 2 {
		t.Errorf("expected requests=2, got %d", counts.Requests)
	}
	if counts.TotalSuccesses != 1 {
		t.Errorf("expected successes=1, got %d", counts.TotalSuccesses)
	}
	if counts.TotalFailures != 1 {
		t.Errorf("expected failures=1, got %d", counts.TotalFailures)
	}
}

// ==================== Reset and utility tests ====================

func TestReset(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-reset",
		FailureThreshold: 3,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()

	// Create some state
	ar, _ := store.Allow(ctx, name)
	store.RecordSuccess(ctx, name, ar.Generation)

	err := store.Reset(ctx, name)
	if err != nil {
		t.Fatalf("Reset failed: %v", err)
	}

	state, _, _ := store.GetState(ctx, name)
	if state != distbreak.StateClosed {
		t.Errorf("after reset, expected Closed, got %v", state)
	}
}

func TestWithKeyPrefix(t *testing.T) {
	rdb := newTestClient(t)
	defer rdb.Close()

	st := distbreak.Settings{
		Name:             "test-prefix",
		FailureThreshold: 5,
		Timeout:          10 * time.Second,
	}
	store := NewStore(rdb, st, WithKeyPrefix("myapp:"))

	expected := "myapp:test-prefix"
	actual := store.buildKey("test-prefix")
	if actual != expected {
		t.Errorf("expected key=%s, got key=%s", expected, actual)
	}

	rdb.Del(context.Background(), expected)
}

// ==================== Sliding window rotation tests ====================

// TestSlidingWindowLazyRotation verifies that bucket rotation subtracts
// expired bucket counts from totals instead of resetting everything.
func TestSlidingWindowLazyRotation(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-lazy-rotation",
		FailureThreshold: 100,
		Interval:         10 * time.Second,
		BucketPeriod:     2 * time.Second, // 5 buckets
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()
	key := store.buildKey(name)
	rdb := store.client.(*redis.Client)

	// Record data in bucket 0 (age=0)
	ar, _ := store.Allow(ctx, name)               // b0_req=1, requests=1
	store.RecordSuccess(ctx, name, ar.Generation) // b0_suc=1, successes=1

	counts, _ := store.GetCounts(ctx, name)
	if counts.Requests != 1 || counts.TotalSuccesses != 1 {
		t.Fatalf("initial: expected requests=1,successes=1; got requests=%d,successes=%d",
			counts.Requests, counts.TotalSuccesses)
	}

	// Manually advance start so that age=2 (bucket 0 is now 2 steps behind)
	// The roll will: step=1 clears b1 (empty), step=2 clears b2 (empty).
	// Bucket 0 data remains. Then we write to b2.
	redisTime, _ := rdb.Time(ctx).Result()
	rdb.HSet(ctx, key, "start", redisTime.UnixMilli()-5000) // 5s ago → age=2

	ar, _ = store.Allow(ctx, name) // rolls to age=2, writes to b2
	if !ar.Allowed {
		t.Fatal("should be allowed")
	}

	counts, _ = store.GetCounts(ctx, name)
	// b0 still has {req:1,suc:1}, b1 was empty (cleared), b2 has {req:1}
	if counts.Requests != 2 {
		t.Errorf("expected requests=2 (b0:1 + b2:1), got %d", counts.Requests)
	}
	if counts.TotalSuccesses != 1 {
		t.Errorf("expected successes=1 (b0:1), got %d", counts.TotalSuccesses)
	}

	// Now advance to age=6 (diff=4 < 5, so rotate 4 steps: 3,4,0,1)
	// Step 3 clears b3 (empty), step 4 clears b4 (empty),
	// step 5 clears b0 ({req:1,suc:1}), step 6 clears b1 (empty).
	rdb.HSet(ctx, key, "start", redisTime.UnixMilli()-13000) // 13s ago → age=6

	ar, _ = store.Allow(ctx, name) // rolls to age=6, b0 rotated out
	counts, _ = store.GetCounts(ctx, name)

	// b0 was rotated out: its req=1,suc=1 subtracted from totals.
	// b2 still has req=1. New Allow added req=1 to b1 (6%5=1).
	if counts.Requests != 2 {
		t.Errorf("expected requests=2 (b2:1 + new:1, b0 rotated out), got %d", counts.Requests)
	}
	if counts.TotalSuccesses != 0 {
		t.Errorf("expected successes=0 (b0's suc subtracted), got %d", counts.TotalSuccesses)
	}

	// Verify b0 was cleared
	b0Req, _ := rdb.HGet(ctx, key, "b0_req").Int64()
	if b0Req != 0 {
		t.Errorf("bucket 0 should be cleared after rotation, got b0_req=%d", b0Req)
	}
}

// TestSlidingWindowConsecFailPreservedAcrossRotation verifies that consecutive
// failure counters are NOT reset when buckets rotate. This ensures the breaker
// can still trip even if failures straddle a window boundary.
func TestSlidingWindowConsecFailPreservedAcrossRotation(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-consec-across-window",
		FailureThreshold: 5,
		Interval:         10 * time.Second,
		BucketPeriod:     2 * time.Second, // 5 buckets
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()
	key := store.buildKey(name)
	rdb := store.client.(*redis.Client)

	// Record 3 failures in bucket 0
	ar, _ := store.Allow(ctx, name)
	for i := 0; i < 3; i++ {
		store.RecordFailure(ctx, name, ar.Generation)
	}

	counts, _ := store.GetCounts(ctx, name)
	if counts.ConsecutiveFailures != 3 {
		t.Fatalf("expected consec_fail=3, got %d", counts.ConsecutiveFailures)
	}

	// Advance past bucket 0 (simulate 3s elapsed → age=1, bucket 0 rotates out)
	redisTime, _ := rdb.Time(ctx).Result()
	rdb.HSet(ctx, key, "start", redisTime.UnixMilli()-3000)

	// Allow triggers rotation. consec_fail should NOT be reset.
	ar, _ = store.Allow(ctx, name)
	if !ar.Allowed {
		t.Fatal("should be allowed")
	}

	counts, _ = store.GetCounts(ctx, name)
	if counts.ConsecutiveFailures != 3 {
		t.Errorf("consec_fail should survive rotation, got %d", counts.ConsecutiveFailures)
	}

	// 2 more failures in bucket 1 should bring consec_fail to 5
	store.RecordFailure(ctx, name, ar.Generation)
	ar, _ = store.Allow(ctx, name)
	store.RecordFailure(ctx, name, ar.Generation)

	counts, _ = store.GetCounts(ctx, name)
	if counts.ConsecutiveFailures != 5 {
		t.Errorf("expected consec_fail=5 (3 preserved + 2 new), got %d", counts.ConsecutiveFailures)
	}
}

// TestSlidingWindowFullExpiry verifies that when all buckets expire
// (diff >= num_buckets), totals are cleared but consec counters survive.
func TestSlidingWindowFullExpiry(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-full-expiry",
		FailureThreshold: 100,
		Interval:         10 * time.Second,
		BucketPeriod:     2 * time.Second, // 5 buckets
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()
	key := store.buildKey(name)
	rdb := store.client.(*redis.Client)

	// Record some data
	ar, _ := store.Allow(ctx, name)
	store.RecordFailure(ctx, name, ar.Generation)

	counts, _ := store.GetCounts(ctx, name)
	if counts.TotalFailures != 1 {
		t.Fatalf("expected failures=1, got %d", counts.TotalFailures)
	}

	// Advance past entire window (simulate 15s elapsed → age=7, diff>=5)
	redisTime, _ := rdb.Time(ctx).Result()
	rdb.HSet(ctx, key, "start", redisTime.UnixMilli()-15000)

	ar, _ = store.Allow(ctx, name)

	counts, _ = store.GetCounts(ctx, name)
	// Totals should be cleared (only the new Allow's request remains)
	if counts.Requests != 1 {
		t.Errorf("expected requests=1 (fresh after full clear), got %d", counts.Requests)
	}
	if counts.TotalFailures != 0 {
		t.Errorf("expected failures=0 (old data expired), got %d", counts.TotalFailures)
	}
	// Consec counters should NOT be reset by rotation
	if counts.ConsecutiveFailures == 0 {
		t.Error("consec_fail should survive full window expiry (it was 1 before)")
	}
}

// ==================== Concurrent access test ====================

func TestConcurrentAccess(t *testing.T) {
	st := distbreak.Settings{
		Name:             "test-concurrent",
		FailureThreshold: 100,
		MaxRequests:      50,
		Timeout:          10 * time.Second,
	}
	store, name := newTestStore(t, st)
	ctx := context.Background()

	// Initialize
	store.Allow(ctx, name)

	var wg sync.WaitGroup
	var mu sync.Mutex
	successCount := 0
	failCount := 0

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()

			ar, err := store.Allow(ctx, name)
			if err != nil {
				t.Errorf("goroutine %d Allow error: %v", idx, err)
				return
			}
			if ar.Allowed {
				if idx%3 == 0 {
					store.RecordFailure(ctx, name, ar.Generation)
					mu.Lock()
					failCount++
					mu.Unlock()
				} else {
					store.RecordSuccess(ctx, name, ar.Generation)
					mu.Lock()
					successCount++
					mu.Unlock()
				}
			}
		}(i)
	}
	wg.Wait()

	t.Logf("Concurrent test done: success=%d, fail=%d", successCount, failCount)

	state, _, err := store.GetState(ctx, name)
	if err != nil {
		t.Fatalf("GetState failed: %v", err)
	}
	t.Logf("Final state: %s", state)

	counts, _ := store.GetCounts(ctx, name)
	t.Logf("Final counts: requests=%d, successes=%d, failures=%d",
		counts.Requests, counts.TotalSuccesses, counts.TotalFailures)
}

// ==================== Integration test ====================

func TestIntegrationWithCircuitBreaker(t *testing.T) {
	rdb := newTestClient(t)

	st := distbreak.Settings{
		Name:             "test-integration",
		FailureThreshold: 3,
		MaxRequests:      1,
		Timeout:          2 * time.Second,
	}

	rs := NewStore(rdb, st)
	cb := distbreak.NewCircuitBreaker[string](st, rs)

	name := cb.Name()
	t.Cleanup(func() {
		ctx := context.Background()
		rdb.Del(ctx, rs.buildKey(name))
		rdb.Close()
	})

	// Normal request should succeed
	result, err := cb.Execute(context.Background(), func() (string, error) {
		return "hello", nil
	})
	if err != nil {
		t.Fatalf("normal request should not fail: %v", err)
	}
	if result != "hello" {
		t.Errorf("expected result=hello, got %s", result)
	}

	// 3 failures should trip (via ReadyToTrip default: ConsecutiveFailures >= 3)
	for i := 0; i < 3; i++ {
		_, err := cb.Execute(context.Background(), func() (string, error) {
			return "", fmt.Errorf("error %d", i)
		})
		if err == nil {
			t.Fatal("expected error")
		}
	}

	// Should be open now
	_, err = cb.Execute(context.Background(), func() (string, error) {
		return "should not reach", nil
	})
	if !errors.Is(err, distbreak.ErrOpenState) {
		t.Errorf("expected ErrOpenState after trip, got err=%v", err)
	}

	t.Log("CircuitBreaker + RedisStore integration test passed")
}
