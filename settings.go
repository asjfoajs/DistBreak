package distbreak

import "time"

// Settings configures the behavior of a distributed circuit breaker.
type Settings struct {
	// Name is the circuit breaker name, used as the Redis key prefix.
	Name string

	// MaxRequests is the maximum number of requests allowed in HalfOpen state.
	// If 0, defaults to 1.
	MaxRequests uint32

	// Interval is the statistical window period in Closed state.
	// Counters reset every Interval. If <= 0, counters accumulate indefinitely.
	Interval time.Duration

	// Timeout is the duration of the Open state (cooling period).
	// After Timeout, the breaker transitions to HalfOpen for probing.
	// If <= 0, defaults to 60 seconds.
	Timeout time.Duration

	// BucketPeriod is the duration of each time bucket in the sliding window.
	// The number of buckets = Interval / BucketPeriod.
	// If 0 (or if Interval <= 0), a single fixed window is used (1 bucket).
	// Must be <= Interval. Typical values: 1-10 seconds.
	BucketPeriod time.Duration

	// FailureThreshold is the consecutive failure count threshold for tripping.
	// Used as fallback when ReadyToTrip is nil.
	// If 0, defaults to 5.
	FailureThreshold uint32

	// ReadyToTrip is called after each failure in Closed state with the current
	// counts. Returns true to trip the breaker (Closed -> Open).
	// If nil, FailureThreshold is used (consecutive failures >= threshold).
	ReadyToTrip func(counts Counts) bool

	// IsSuccessful is called with the error returned by the protected request.
	// Returns true if the request should be counted as a success.
	// If nil, all non-nil errors are treated as failures.
	IsSuccessful func(err error) bool

	// IsExcluded is called with the error returned by the protected request.
	// Returns true if the request should be excluded from counting entirely
	// (neither success nor failure). Useful for expected errors (e.g. validation).
	// If nil, no errors are excluded.
	// Evaluated before IsSuccessful.
	IsExcluded func(err error) bool

	// OnStateChange is called when the circuit breaker transitions between states.
	// All transitions are reported, including Open -> HalfOpen.
	OnStateChange func(name string, from State, to State)

	// OnError is called when a store operation fails during the recording phase
	// (after the request has already completed). This includes failures in
	// GetState, RecordSuccess, RecordFailure, RecordExclusion, and SetState.
	// If nil, errors are silently discarded.
	// Use this for monitoring, logging, or metrics — not for control flow.
	OnError func(name string, op string, err error)
}

// WithDefaults returns a copy of Settings with zero values replaced by defaults.
func (s Settings) WithDefaults() Settings {
	d := s
	if d.MaxRequests == 0 {
		d.MaxRequests = 1
	}
	if d.Timeout <= 0 {
		d.Timeout = 60 * time.Second
	}
	if d.FailureThreshold == 0 {
		d.FailureThreshold = 5
	}
	if d.IsSuccessful == nil {
		d.IsSuccessful = func(err error) bool { return err == nil }
	}
	if d.IsExcluded == nil {
		d.IsExcluded = func(_ error) bool { return false }
	}
	if d.ReadyToTrip == nil {
		threshold := d.FailureThreshold
		d.ReadyToTrip = func(counts Counts) bool {
			return counts.ConsecutiveFailures >= threshold
		}
	}
	// BucketPeriod defaults:
	//   - Interval > 0, BucketPeriod == 0: single fixed window → BucketPeriod = Interval
	//   - Interval > 0, BucketPeriod > Interval: clamp to Interval (single bucket)
	//   - Interval == 0: no windowing → both stay 0, single bucket, no rotation
	if d.Interval > 0 && d.BucketPeriod <= 0 {
		d.BucketPeriod = d.Interval
	} else if d.Interval > 0 && d.BucketPeriod > d.Interval {
		d.BucketPeriod = d.Interval
	}
	return d
}

// NumBuckets returns the number of time buckets for the sliding window.
// Returns 1 if Interval or BucketPeriod is not configured (fixed window).
func (s Settings) NumBuckets() int {
	if s.Interval <= 0 || s.BucketPeriod <= 0 {
		return 1
	}
	n := int(s.Interval / s.BucketPeriod)
	if n < 1 {
		n = 1
	}
	return n
}
