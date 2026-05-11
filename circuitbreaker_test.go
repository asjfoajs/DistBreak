package distbreak

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// mockStore implements the Store interface for testing.
type mockStore struct {
	allowFunc         func(ctx context.Context, name string) (AllowResult, error)
	recordSuccessFn   func(ctx context.Context, name string, generation uint64) (RecordResult, error)
	recordFailureFn   func(ctx context.Context, name string, generation uint64) (RecordResult, error)
	recordExclusionFn func(ctx context.Context, name string, generation uint64) error
	getStateFn        func(ctx context.Context, name string) (State, uint64, error)
	getCountsFn       func(ctx context.Context, name string) (Counts, error)
	setStateFn        func(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error)
}

func (m *mockStore) Allow(ctx context.Context, name string) (AllowResult, error) {
	if m.allowFunc != nil {
		return m.allowFunc(ctx, name)
	}
	return AllowResult{Allowed: true, Generation: 1, State: StateClosed, PrevState: StateClosed}, nil
}

func (m *mockStore) RecordSuccess(ctx context.Context, name string, generation uint64) (RecordResult, error) {
	if m.recordSuccessFn != nil {
		return m.recordSuccessFn(ctx, name, generation)
	}
	return RecordResult{Applied: true}, nil
}

func (m *mockStore) RecordFailure(ctx context.Context, name string, generation uint64) (RecordResult, error) {
	if m.recordFailureFn != nil {
		return m.recordFailureFn(ctx, name, generation)
	}
	return RecordResult{Applied: true}, nil
}

func (m *mockStore) RecordExclusion(ctx context.Context, name string, generation uint64) error {
	if m.recordExclusionFn != nil {
		return m.recordExclusionFn(ctx, name, generation)
	}
	return nil
}

func (m *mockStore) GetState(ctx context.Context, name string) (State, uint64, error) {
	if m.getStateFn != nil {
		return m.getStateFn(ctx, name)
	}
	return StateClosed, 1, nil
}

func (m *mockStore) GetCounts(ctx context.Context, name string) (Counts, error) {
	if m.getCountsFn != nil {
		return m.getCountsFn(ctx, name)
	}
	return Counts{}, nil
}

func (m *mockStore) SetState(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error) {
	if m.setStateFn != nil {
		return m.setStateFn(ctx, name, state, expectedGeneration)
	}
	return true, nil
}

// ==================== CircuitBreaker core tests ====================

func TestNewCircuitBreakerEmptyNamePanics(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic when Name is empty")
		}
		msg, ok := r.(string)
		if !ok || msg != "distbreak: Settings.Name must not be empty" {
			t.Errorf("unexpected panic message: %v", r)
		}
	}()
	NewCircuitBreaker[string](Settings{}, &mockStore{})
}

func TestNewCircuitBreakerDefaults(t *testing.T) {
	st := Settings{Name: "test"}
	s := &mockStore{}
	cb := NewCircuitBreaker[string](st, s)

	if cb.Name() != "test" {
		t.Errorf("expected name=test, got name=%s", cb.Name())
	}
	if cb.Timeout() != 60*time.Second {
		t.Errorf("expected timeout=60s, got timeout=%v", cb.Timeout())
	}
}

func TestExecuteSuccess(t *testing.T) {
	var allowCalled, successCalled bool

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			allowCalled = true
			return AllowResult{Allowed: true, Generation: 1, State: StateClosed}, nil
		},
		recordSuccessFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			successCalled = true
			return RecordResult{Applied: true}, nil
		},
	}

	cb := NewCircuitBreaker[string](Settings{Name: "test"}, s)
	result, err := cb.Execute(context.Background(), func() (string, error) {
		return "ok", nil
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result != "ok" {
		t.Errorf("expected result=ok, got result=%s", result)
	}
	if !allowCalled {
		t.Error("Allow should have been called")
	}
	if !successCalled {
		t.Error("RecordSuccess should have been called")
	}
}

func TestExecuteFail(t *testing.T) {
	var failCalled bool

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true, Generation: 1, State: StateClosed}, nil
		},
		recordFailureFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			failCalled = true
			return RecordResult{Applied: true, Counts: Counts{ConsecutiveFailures: 1}}, nil
		},
		getCountsFn: func(ctx context.Context, name string) (Counts, error) {
			return Counts{ConsecutiveFailures: 1}, nil
		},
		setStateFn: func(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error) {
			return false, nil // don't trip in this test
		},
	}

	cb := NewCircuitBreaker[string](Settings{Name: "test", FailureThreshold: 5}, s)
	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "", errors.New("business error")
	})

	if err == nil {
		t.Fatal("expected an error")
	}
	if err.Error() != "business error" {
		t.Errorf("expected error='business error', got='%s'", err.Error())
	}
	if !failCalled {
		t.Error("RecordFailure should have been called")
	}
}

func TestExecuteRejectedByOpenState(t *testing.T) {
	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: false, Generation: 1, State: StateOpen}, ErrOpenState
		},
	}

	cb := NewCircuitBreaker[string](Settings{Name: "test"}, s)
	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "should not execute", nil
	})

	if !errors.Is(err, ErrOpenState) {
		t.Errorf("expected ErrOpenState, got err=%v", err)
	}
}

func TestExecuteRejectedByTooManyRequests(t *testing.T) {
	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: false, Generation: 1, State: StateHalfOpen}, ErrTooManyRequests
		},
	}

	cb := NewCircuitBreaker[string](Settings{Name: "test"}, s)
	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "should not execute", nil
	})

	if !errors.Is(err, ErrTooManyRequests) {
		t.Errorf("expected ErrTooManyRequests, got err=%v", err)
	}
}

func TestExecuteStoreError(t *testing.T) {
	storeErr := errors.New("redis connection lost")

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true}, storeErr
		},
	}

	cb := NewCircuitBreaker[string](Settings{Name: "test"}, s)
	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "", nil
	})

	if err == nil {
		t.Fatal("expected an error")
	}
	if !errors.Is(err, storeErr) {
		t.Errorf("expected storeErr, got err=%v", err)
	}
}

func TestExecutePanic(t *testing.T) {
	var failCalled bool

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true, Generation: 1, State: StateClosed}, nil
		},
		recordFailureFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			failCalled = true
			return RecordResult{Applied: true, Counts: Counts{ConsecutiveFailures: 1}}, nil
		},
		getCountsFn: func(ctx context.Context, name string) (Counts, error) {
			return Counts{ConsecutiveFailures: 1}, nil
		},
		setStateFn: func(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error) {
			return false, nil
		},
	}

	cb := NewCircuitBreaker[string](Settings{Name: "test", FailureThreshold: 5}, s)

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic to be re-thrown")
		}
		if r != "boom" {
			t.Errorf("expected panic='boom', got panic='%v'", r)
		}
		if !failCalled {
			t.Error("RecordFailure should have been called on panic")
		}
	}()

	_, _ = cb.Execute(context.Background(), func() (string, error) {
		panic("boom")
	})
}

func TestExecuteConcurrent(t *testing.T) {
	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true, Generation: 1, State: StateClosed}, nil
		},
		recordSuccessFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			return RecordResult{Applied: true}, nil
		},
		recordFailureFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			return RecordResult{Applied: true}, nil
		},
		getCountsFn: func(ctx context.Context, name string) (Counts, error) {
			return Counts{}, nil
		},
		setStateFn: func(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error) {
			return false, nil
		},
	}

	cb := NewCircuitBreaker[int](Settings{Name: "test", FailureThreshold: 100}, s)

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			val, err := cb.Execute(context.Background(), func() (int, error) {
				return idx, nil
			})
			if err != nil {
				t.Errorf("concurrent request %d unexpected error: %v", idx, err)
			}
			if val != idx {
				t.Errorf("concurrent request %d expected val=%d, got val=%d", idx, idx, val)
			}
		}(i)
	}
	wg.Wait()
}

func TestExecuteContextCancellation(t *testing.T) {
	storeErr := errors.New("context canceled")

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			select {
			case <-ctx.Done():
				return AllowResult{Allowed: false}, storeErr
			default:
				return AllowResult{Allowed: true, Generation: 1}, nil
			}
		},
	}

	cb := NewCircuitBreaker[string](Settings{Name: "test"}, s)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := cb.Execute(ctx, func() (string, error) {
		return "should not execute", nil
	})

	if err == nil {
		t.Fatal("expected an error")
	}
	if !errors.Is(err, storeErr) {
		t.Errorf("expected storeErr, got err=%v", err)
	}
}

// ==================== Callback tests ====================

func TestIsExcludedCallback(t *testing.T) {
	var exclusionCalled bool

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true, Generation: 1, State: StateClosed}, nil
		},
		recordExclusionFn: func(ctx context.Context, name string, generation uint64) error {
			exclusionCalled = true
			return nil
		},
		recordSuccessFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			t.Error("RecordSuccess should not be called for excluded errors")
			return RecordResult{Applied: true}, nil
		},
		recordFailureFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			t.Error("RecordFailure should not be called for excluded errors")
			return RecordResult{Applied: true}, nil
		},
	}

	cb := NewCircuitBreaker[string](Settings{
		Name: "test",
		IsExcluded: func(err error) bool {
			return err.Error() == "validation error"
		},
	}, s)

	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "", errors.New("validation error")
	})

	if err == nil {
		t.Fatal("expected error to be returned to caller")
	}
	if err.Error() != "validation error" {
		t.Errorf("expected 'validation error', got '%s'", err.Error())
	}
	if !exclusionCalled {
		t.Error("RecordExclusion should have been called")
	}
}

func TestIsSuccessfulCallback(t *testing.T) {
	var successCalled bool

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true, Generation: 1, State: StateClosed}, nil
		},
		recordSuccessFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			successCalled = true
			return RecordResult{Applied: true}, nil
		},
		recordFailureFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			t.Error("RecordFailure should not be called when IsSuccessful returns true")
			return RecordResult{Applied: true}, nil
		},
		getCountsFn: func(ctx context.Context, name string) (Counts, error) {
			return Counts{}, nil
		},
		setStateFn: func(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error) {
			return false, nil
		},
	}

	cb := NewCircuitBreaker[string](Settings{
		Name: "test",
		IsSuccessful: func(err error) bool {
			return err.Error() == "acceptable error"
		},
	}, s)

	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "", errors.New("acceptable error")
	})

	if err == nil {
		t.Fatal("expected error to be returned to caller")
	}
	if !successCalled {
		t.Error("RecordSuccess should have been called for IsSuccessful=true error")
	}
}

func TestReadyToTripCallback(t *testing.T) {
	var stateChanged bool
	var fromState, toState State

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true, Generation: 1, State: StateClosed}, nil
		},
		recordFailureFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			return RecordResult{Applied: true, Counts: Counts{ConsecutiveFailures: 3, TotalFailures: 3}}, nil
		},
		setStateFn: func(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error) {
			return true, nil
		},
	}

	cb := NewCircuitBreaker[string](Settings{
		Name: "test",
		ReadyToTrip: func(counts Counts) bool {
			return counts.TotalFailures >= 3
		},
		OnStateChange: func(name string, from, to State) {
			stateChanged = true
			fromState = from
			toState = to
		},
	}, s)

	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "", errors.New("fail")
	})

	if err == nil {
		t.Fatal("expected error")
	}
	if !stateChanged {
		t.Error("OnStateChange should have been called")
	}
	if fromState != StateClosed {
		t.Errorf("expected from=closed, got from=%v", fromState)
	}
	if toState != StateOpen {
		t.Errorf("expected to=open, got to=%v", toState)
	}
}

// TestDefaultTripUsesCounts verifies that the default trip strategy uses
// the Counts snapshot from RecordResult directly (no extra GetCounts call).
func TestDefaultTripNoExtraGetCounts(t *testing.T) {
	var stateChanged bool

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true, Generation: 1, State: StateClosed}, nil
		},
		recordFailureFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			return RecordResult{Applied: true, Counts: Counts{ConsecutiveFailures: 5}}, nil
		},
		setStateFn: func(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error) {
			return true, nil
		},
	}

	cb := NewCircuitBreaker[string](Settings{
		Name:             "test",
		FailureThreshold: 5, // default strategy
		OnStateChange: func(name string, from, to State) {
			stateChanged = true
		},
	}, s)

	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "", errors.New("fail")
	})

	if err == nil {
		t.Fatal("expected error")
	}
	if !stateChanged {
		t.Error("OnStateChange should have been called")
	}
}

func TestOnStateChangeHalfOpenToClosed(t *testing.T) {
	var stateChanged bool
	var fromState, toState State

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true, Generation: 1, State: StateHalfOpen}, nil
		},
		getStateFn: func(ctx context.Context, name string) (State, uint64, error) {
			return StateHalfOpen, 1, nil
		},
		recordSuccessFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			return RecordResult{Applied: true, Counts: Counts{ConsecutiveSuccesses: 1}}, nil
		},
		setStateFn: func(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error) {
			return true, nil
		},
	}

	cb := NewCircuitBreaker[string](Settings{
		Name:        "test",
		MaxRequests: 1,
		OnStateChange: func(name string, from, to State) {
			stateChanged = true
			fromState = from
			toState = to
		},
	}, s)

	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "ok", nil
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !stateChanged {
		t.Error("OnStateChange should have been called on HalfOpen -> Closed")
	}
	if fromState != StateHalfOpen {
		t.Errorf("expected from=half-open, got from=%v", fromState)
	}
	if toState != StateClosed {
		t.Errorf("expected to=closed, got to=%v", toState)
	}
}

// TestOnStateChangeOpenToHalfOpen verifies that the Open→HalfOpen transition
// (which happens atomically inside Allow) still fires the OnStateChange callback.
func TestOnStateChangeOpenToHalfOpen(t *testing.T) {
	var transitions []struct{ from, to State }

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{
				Allowed:    true,
				Generation: 2,
				State:      StateHalfOpen,
				PrevState:  StateOpen,
			}, nil
		},
		recordSuccessFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			return RecordResult{Applied: true, Counts: Counts{ConsecutiveSuccesses: 1}}, nil
		},
	}

	cb := NewCircuitBreaker[string](Settings{
		Name:        "test",
		MaxRequests: 2, // need 2 consecutive successes, so 1 won't trigger recovery
		OnStateChange: func(name string, from, to State) {
			transitions = append(transitions, struct{ from, to State }{from, to})
		},
	}, s)

	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "ok", nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(transitions) != 1 {
		t.Fatalf("expected 1 transition, got %d", len(transitions))
	}
	if transitions[0].from != StateOpen {
		t.Errorf("expected from=open, got from=%v", transitions[0].from)
	}
	if transitions[0].to != StateHalfOpen {
		t.Errorf("expected to=half-open, got to=%v", transitions[0].to)
	}
}

// TestHalfOpenFailureImmediatelyTrips verifies that a single failure in HalfOpen
// immediately transitions back to Open (no readyToTrip evaluation needed).
func TestHalfOpenFailureImmediatelyTrips(t *testing.T) {
	var stateChanged bool
	var fromState, toState State

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true, Generation: 1, State: StateHalfOpen}, nil
		},
		getStateFn: func(ctx context.Context, name string) (State, uint64, error) {
			return StateHalfOpen, 1, nil
		},
		recordFailureFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			return RecordResult{Applied: true, Counts: Counts{ConsecutiveFailures: 1}}, nil
		},
		// GetCounts should NOT be called — HalfOpen failure bypasses readyToTrip
		getCountsFn: func(ctx context.Context, name string) (Counts, error) {
			t.Error("GetCounts should not be called for HalfOpen failure")
			return Counts{}, nil
		},
		setStateFn: func(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error) {
			return true, nil
		},
	}

	cb := NewCircuitBreaker[string](Settings{
		Name:             "test",
		FailureThreshold: 5, // high threshold — HalfOpen should still trip immediately
		OnStateChange: func(name string, from, to State) {
			stateChanged = true
			fromState = from
			toState = to
		},
	}, s)

	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "", errors.New("probe failed")
	})

	if err == nil {
		t.Fatal("expected error")
	}
	if !stateChanged {
		t.Error("OnStateChange should have been called")
	}
	if fromState != StateHalfOpen {
		t.Errorf("expected from=half-open, got from=%v", fromState)
	}
	if toState != StateOpen {
		t.Errorf("expected to=open, got to=%v", toState)
	}
}

// TestIsSuccessfulInHalfOpenRecovery verifies that when IsSuccessful returns true
// for an error in HalfOpen state, the recovery logic (HalfOpen -> Closed) works.
func TestIsSuccessfulInHalfOpenRecovery(t *testing.T) {
	var stateChanged bool
	var fromState, toState State

	s := &mockStore{
		allowFunc: func(ctx context.Context, name string) (AllowResult, error) {
			return AllowResult{Allowed: true, Generation: 1, State: StateHalfOpen}, nil
		},
		getStateFn: func(ctx context.Context, name string) (State, uint64, error) {
			return StateHalfOpen, 1, nil
		},
		recordSuccessFn: func(ctx context.Context, name string, generation uint64) (RecordResult, error) {
			return RecordResult{Applied: true, Counts: Counts{ConsecutiveSuccesses: 1}}, nil
		},
		setStateFn: func(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error) {
			return true, nil
		},
	}

	cb := NewCircuitBreaker[string](Settings{
		Name:        "test",
		MaxRequests: 1,
		IsSuccessful: func(err error) bool {
			return err.Error() == "acceptable"
		},
		OnStateChange: func(name string, from, to State) {
			stateChanged = true
			fromState = from
			toState = to
		},
	}, s)

	_, err := cb.Execute(context.Background(), func() (string, error) {
		return "", errors.New("acceptable")
	})

	if err == nil {
		t.Fatal("expected error returned to caller")
	}
	if !stateChanged {
		t.Error("OnStateChange should have been called (HalfOpen -> Closed via IsSuccessful)")
	}
	if fromState != StateHalfOpen {
		t.Errorf("expected from=half-open, got from=%v", fromState)
	}
	if toState != StateClosed {
		t.Errorf("expected to=closed, got to=%v", toState)
	}
}

// ==================== State tests ====================

func TestStateString(t *testing.T) {
	tests := []struct {
		state State
		want  string
	}{
		{StateClosed, "closed"},
		{StateHalfOpen, "half-open"},
		{StateOpen, "open"},
		{State(99), "unknown state: 99"},
	}
	for _, tt := range tests {
		got := tt.state.String()
		if got != tt.want {
			t.Errorf("State(%d).String() = %q, want %q", tt.state, got, tt.want)
		}
	}
}

// ==================== Settings tests ====================

func TestSettingsWithDefaults(t *testing.T) {
	st := Settings{Name: "test"}.WithDefaults()

	if st.MaxRequests != 1 {
		t.Errorf("default MaxRequests should be 1, got %d", st.MaxRequests)
	}
	if st.Timeout != 60*time.Second {
		t.Errorf("default Timeout should be 60s, got %v", st.Timeout)
	}
	if st.FailureThreshold != 5 {
		t.Errorf("default FailureThreshold should be 5, got %d", st.FailureThreshold)
	}
}

func TestSettingsCustomValues(t *testing.T) {
	st := Settings{
		Name:             "test",
		MaxRequests:      3,
		Timeout:          10 * time.Second,
		FailureThreshold: 10,
	}.WithDefaults()

	if st.MaxRequests != 3 {
		t.Errorf("custom MaxRequests=3 should not be overridden, got %d", st.MaxRequests)
	}
	if st.Timeout != 10*time.Second {
		t.Errorf("custom Timeout=10s should not be overridden, got %v", st.Timeout)
	}
	if st.FailureThreshold != 10 {
		t.Errorf("custom FailureThreshold=10 should not be overridden, got %d", st.FailureThreshold)
	}
}

func TestSettingsNumBuckets(t *testing.T) {
	tests := []struct {
		name                string
		settings            Settings
		wantBuckets         int
		wantBucketPeriodSet bool // whether BucketPeriod should be auto-filled
	}{
		{"no interval", Settings{Name: "t"}, 1, false},
		{"interval without bucket period", Settings{Name: "t", Interval: 60 * time.Second}, 1, true},
		{"interval with bucket period", Settings{Name: "t", Interval: 60 * time.Second, BucketPeriod: 10 * time.Second}, 6, false},
		{"bucket period larger than interval", Settings{Name: "t", Interval: 5 * time.Second, BucketPeriod: 10 * time.Second}, 1, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			st := tt.settings.WithDefaults()
			got := st.NumBuckets()
			if got != tt.wantBuckets {
				t.Errorf("NumBuckets() = %d, want %d", got, tt.wantBuckets)
			}
			// Verify BucketPeriod is filled when Interval is set but BucketPeriod was 0
			if tt.wantBucketPeriodSet && st.BucketPeriod != st.Interval {
				t.Errorf("BucketPeriod should default to Interval=%v, got %v", st.Interval, st.BucketPeriod)
			}
		})
	}
}

// ==================== Error tests ====================

func TestErrorsSentinel(t *testing.T) {
	if !errors.Is(ErrOpenState, ErrOpenState) {
		t.Error("ErrOpenState should match itself")
	}
	if !errors.Is(ErrTooManyRequests, ErrTooManyRequests) {
		t.Error("ErrTooManyRequests should match itself")
	}
	if errors.Is(ErrOpenState, ErrTooManyRequests) {
		t.Error("ErrOpenState and ErrTooManyRequests should not match each other")
	}
}
