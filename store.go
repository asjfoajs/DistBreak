package distbreak

import "context"

// Store is the abstract interface for distributed circuit breaker state storage.
//
// The interface uses a two-phase protocol:
//   - Phase 1: Allow() performs atomic gatekeeping (state check, Open->HalfOpen transition)
//   - Phase 2: Record*/SetState record outcomes and perform Go-evaluated state transitions
//
// This split allows Go callbacks (IsSuccessful, ReadyToTrip, etc.) to participate
// in state machine decisions while keeping atomic operations in the store layer.
type Store interface {
	// Allow checks whether the request is allowed through.
	// Performs atomic state-based gatekeeping:
	//   - Open (not expired): reject
	//   - Open (expired): transition to HalfOpen, allow
	//   - HalfOpen (at limit): reject
	//   - HalfOpen (under limit): allow, increment half_reqs
	//   - Closed: allow, increment request count in current bucket
	//
	// Returns AllowResult with generation (for CAS in Record*) and current state.
	Allow(ctx context.Context, name string) (AllowResult, error)

	// RecordSuccess records a successful request outcome.
	// The generation must match the one from Allow; otherwise the record is ignored
	// (stale generation from a previous state).
	// Returns whether the record was applied and a snapshot of current counts.
	RecordSuccess(ctx context.Context, name string, generation uint64) (RecordResult, error)

	// RecordFailure records a failed request outcome.
	// The generation must match the one from Allow; otherwise the record is ignored.
	// Returns whether the record was applied and a snapshot of current counts.
	RecordFailure(ctx context.Context, name string, generation uint64) (RecordResult, error)

	// RecordExclusion records an excluded request (neither success nor failure).
	// Used when IsExcluded(err) returns true. The generation must match.
	RecordExclusion(ctx context.Context, name string, generation uint64) error

	// GetState returns the current circuit breaker state and generation.
	GetState(ctx context.Context, name string) (State, uint64, error)

	// GetCounts returns a snapshot of the current rolling window counts.
	// Used by Go code to evaluate ReadyToTrip.
	GetCounts(ctx context.Context, name string) (Counts, error)

	// SetState performs a compare-and-swap state change.
	// Only transitions if the current generation matches expectedGeneration.
	// Returns true if the state was changed, false if the generation was stale.
	SetState(ctx context.Context, name string, state State, expectedGeneration uint64) (bool, error)
}
