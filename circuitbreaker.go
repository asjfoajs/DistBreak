package distbreak

import (
	"context"
	"fmt"
	"time"
)

// CircuitBreaker is the main controller for a distributed circuit breaker.
//
// It uses a two-phase protocol with the Store:
//   - Phase 1: Allow() performs atomic gatekeeping
//   - Phase 2: Record*/SetState record outcomes and evaluate Go callbacks
//
// This design allows Go callbacks (IsSuccessful, ReadyToTrip, OnStateChange)
// to participate in state machine decisions while keeping atomic operations
// in the store layer.
type CircuitBreaker[T any] struct {
	name    string
	store   Store
	timeout time.Duration

	isSuccessful    func(err error) bool
	isExcluded      func(err error) bool
	readyToTrip     func(counts Counts) bool
	onStateChange   func(name string, from State, to State)
	maxRequests     uint32
	failureThreshold uint32
	hasCustomTrip   bool // true when user provided ReadyToTrip
}

// NewCircuitBreaker creates a new distributed circuit breaker instance.
//
// Panics if Settings.Name is empty, since all circuit breakers sharing a
// store would collide on the same key, causing cross-service state pollution.
func NewCircuitBreaker[T any](st Settings, store Store) *CircuitBreaker[T] {
	if st.Name == "" {
		panic("distbreak: Settings.Name must not be empty")
	}
	st = st.WithDefaults()

	cb := new(CircuitBreaker[T])

	cb.name = st.Name
	cb.store = store
	cb.timeout = st.Timeout
	cb.maxRequests = st.MaxRequests
	cb.failureThreshold = st.FailureThreshold
	cb.onStateChange = st.OnStateChange

	if st.IsSuccessful == nil {
		cb.isSuccessful = defaultIsSuccessful
	} else {
		cb.isSuccessful = st.IsSuccessful
	}

	if st.IsExcluded == nil {
		cb.isExcluded = defaultIsExcluded
	} else {
		cb.isExcluded = st.IsExcluded
	}

	if st.ReadyToTrip != nil {
		cb.readyToTrip = st.ReadyToTrip
		cb.hasCustomTrip = true
	}

	return cb
}

func defaultIsSuccessful(err error) bool {
	return err == nil
}

func defaultIsExcluded(_ error) bool {
	return false
}

// Name returns the circuit breaker name.
func (cb *CircuitBreaker[T]) Name() string {
	return cb.name
}

// Execute runs the protected request with context support.
//
// Fail-closed policy: if the Store returns any error (including network
// failures), the request is rejected and the error is propagated to the caller.
func (cb *CircuitBreaker[T]) Execute(ctx context.Context, req func() (T, error)) (T, error) {
	ar, err := cb.store.Allow(ctx, cb.name)
	if err != nil {
		var zero T
		return zero, err
	}
	if !ar.Allowed {
		// Defensive guard: should not happen when err == nil with well-behaved
		// Store implementations, but handle gracefully.
		var zero T
		return zero, ErrOpenState
	}

	// Fire callback for Open→HalfOpen transition (happens atomically in Allow).
	if ar.PrevState != ar.State && cb.onStateChange != nil {
		cb.onStateChange(cb.name, ar.PrevState, ar.State)
	}

	var result T
	var reqErr error

	func() {
		defer func() {
			if r := recover(); r != nil {
				reqErr = fmt.Errorf("panic in request: %v", r)
				cb.onFailure(ctx, ar.State, ar.Generation)
				panic(r)
			}
		}()
		result, reqErr = req()
	}()

	if reqErr != nil {
		cb.handleError(ctx, ar.State, ar.Generation, reqErr)
		return result, reqErr
	}

	cb.onSuccess(ctx, ar.State, ar.Generation)
	return result, nil
}

// Timeout returns the circuit breaker's cooling timeout.
func (cb *CircuitBreaker[T]) Timeout() time.Duration {
	return cb.timeout
}

// handleError evaluates IsExcluded/IsSuccessful callbacks and dispatches
// to the appropriate handler.
func (cb *CircuitBreaker[T]) handleError(ctx context.Context, state State, generation uint64, err error) {
	if cb.isExcluded(err) {
		cb.onExclusion(ctx, generation)
		return
	}

	if cb.isSuccessful(err) {
		cb.onSuccess(ctx, state, generation)
		return
	}

	cb.onFailure(ctx, state, generation)
}

// onSuccess handles a successful outcome.
func (cb *CircuitBreaker[T]) onSuccess(ctx context.Context, state State, generation uint64) {
	rr, err := cb.store.RecordSuccess(ctx, cb.name, generation)
	if err != nil || !rr.Applied {
		return
	}

	switch state {
	case StateClosed:
		// Just record, no transition
	case StateHalfOpen:
		if rr.ConsecSuccesses >= cb.maxRequests {
			ok, _ := cb.store.SetState(ctx, cb.name, StateClosed, generation)
			if ok && cb.onStateChange != nil {
				cb.onStateChange(cb.name, StateHalfOpen, StateClosed)
			}
		}
	}
}

// onFailure handles a failed outcome.
//
// For the default trip strategy (ConsecFailures >= threshold), the
// ConsecFailures from RecordResult is used directly — no extra Redis call.
// For custom ReadyToTrip callbacks that need full Counts, GetCounts is called.
func (cb *CircuitBreaker[T]) onFailure(ctx context.Context, state State, generation uint64) {
	rr, err := cb.store.RecordFailure(ctx, cb.name, generation)
	if err != nil || !rr.Applied {
		return
	}

	switch state {
	case StateClosed:
		var shouldTrip bool
		if cb.hasCustomTrip {
			// Custom callback may inspect TotalFailures, Requests, etc.
			counts, err := cb.store.GetCounts(ctx, cb.name)
			if err != nil {
				return
			}
			shouldTrip = cb.readyToTrip(counts)
		} else {
			// Fast path: use ConsecFailures from RecordResult directly.
			// Avoids an extra Redis round-trip for the common case.
			shouldTrip = rr.ConsecFailures >= cb.failureThreshold
		}
		if shouldTrip {
			ok, _ := cb.store.SetState(ctx, cb.name, StateOpen, generation)
			if ok && cb.onStateChange != nil {
				cb.onStateChange(cb.name, StateClosed, StateOpen)
			}
		}
	case StateHalfOpen:
		// Any failure in HalfOpen immediately trips back to Open
		ok, _ := cb.store.SetState(ctx, cb.name, StateOpen, generation)
		if ok && cb.onStateChange != nil {
			cb.onStateChange(cb.name, StateHalfOpen, StateOpen)
		}
	}
}

// onExclusion records an excluded request (neither success nor failure).
func (cb *CircuitBreaker[T]) onExclusion(ctx context.Context, generation uint64) {
	_ = cb.store.RecordExclusion(ctx, cb.name, generation)
}
