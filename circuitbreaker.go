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

	isSuccessful  func(err error) bool
	isExcluded    func(err error) bool
	readyToTrip   func(counts Counts) bool
	onStateChange func(name string, from State, to State)
	onError       func(name string, op string, err error)
	maxRequests   uint32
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

	return &CircuitBreaker[T]{
		name:          st.Name,
		store:         store,
		timeout:       st.Timeout,
		maxRequests:   st.MaxRequests,
		onStateChange: st.OnStateChange,
		onError:       st.OnError,
		isSuccessful:  st.IsSuccessful,
		isExcluded:    st.IsExcluded,
		readyToTrip:   st.ReadyToTrip,
	}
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
				cb.afterRequest(ctx, ar.Generation, reqErr)
				panic(r)
			}
		}()
		result, reqErr = req()
	}()

	cb.afterRequest(ctx, ar.Generation, reqErr)
	return result, reqErr
}

// Timeout returns the circuit breaker's cooling timeout.
func (cb *CircuitBreaker[T]) Timeout() time.Duration {
	return cb.timeout
}

// afterRequest evaluates IsExcluded/IsSuccessful callbacks and dispatches
// to the appropriate recording handler.
//
// Re-fetches the current state before recording. If the state has changed
// since Allow() (meaning another node transitioned the breaker), the
// generation is stale and recording is skipped entirely.
func (cb *CircuitBreaker[T]) afterRequest(ctx context.Context, generation uint64, reqErr error) {
	currentState, currentGen, err := cb.store.GetState(ctx, cb.name)
	if err != nil {
		cb.errorf("GetState", err)
		return
	}

	// Generation changed since Allow() → stale, skip recording.
	if currentGen != generation {
		return
	}

	if cb.isExcluded(reqErr) {
		cb.onExclusion(ctx, generation)
		return
	}

	if cb.isSuccessful(reqErr) {
		cb.onSuccess(ctx, currentState, generation)
	} else {
		cb.onFailure(ctx, currentState, generation)
	}
}

// onSuccess handles a successful outcome.
func (cb *CircuitBreaker[T]) onSuccess(ctx context.Context, state State, generation uint64) {
	rr, err := cb.store.RecordSuccess(ctx, cb.name, generation)
	if err != nil {
		cb.errorf("RecordSuccess", err)
		return
	}
	if !rr.Applied {
		return
	}

	switch state {
	case StateClosed:
		// Just record, no transition
	case StateHalfOpen:
		if rr.Counts.ConsecutiveSuccesses >= cb.maxRequests {
			ok, err := cb.store.SetState(ctx, cb.name, StateClosed, generation)
			if err != nil {
				cb.errorf("SetState", err)
				return
			}
			if ok && cb.onStateChange != nil {
				cb.onStateChange(cb.name, StateHalfOpen, StateClosed)
			}
		}
	default:
	}
}

// onFailure handles a failed outcome.
// Uses the Counts snapshot returned by RecordFailure to evaluate ReadyToTrip.
func (cb *CircuitBreaker[T]) onFailure(ctx context.Context, state State, generation uint64) {
	rr, err := cb.store.RecordFailure(ctx, cb.name, generation)
	if err != nil {
		cb.errorf("RecordFailure", err)
		return
	}
	if !rr.Applied {
		return
	}

	switch state {
	case StateClosed:
		if cb.readyToTrip(rr.Counts) {
			ok, err := cb.store.SetState(ctx, cb.name, StateOpen, generation)
			if err != nil {
				cb.errorf("SetState", err)
				return
			}
			if ok && cb.onStateChange != nil {
				cb.onStateChange(cb.name, StateClosed, StateOpen)
			}
		}
	case StateHalfOpen:
		// Any failure in HalfOpen immediately trips back to Open
		ok, err := cb.store.SetState(ctx, cb.name, StateOpen, generation)
		if err != nil {
			cb.errorf("SetState", err)
			return
		}
		if ok && cb.onStateChange != nil {
			cb.onStateChange(cb.name, StateHalfOpen, StateOpen)
		}
	default:
	}
}

// onExclusion records an excluded request (neither success nor failure).
func (cb *CircuitBreaker[T]) onExclusion(ctx context.Context, generation uint64) {
	if err := cb.store.RecordExclusion(ctx, cb.name, generation); err != nil {
		cb.errorf("RecordExclusion", err)
	}
}

// errorf reports a store operation error via the OnError callback.
func (cb *CircuitBreaker[T]) errorf(op string, err error) {
	if cb.onError != nil {
		cb.onError(cb.name, op, err)
	}
}
