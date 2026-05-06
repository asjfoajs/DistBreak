// Package distbreak provides a distributed circuit breaker implementation.
// It decouples state machine logic from storage through the Store interface,
// supporting backends like Redis or etcd.
package distbreak

import "fmt"

// State represents the current operational mode of the circuit breaker.
//
//   - StateClosed: Requests flow normally. Success/failure counts are tracked.
//     Transitions to StateOpen if failure thresholds are reached.
//   - StateOpen: All requests are rejected immediately. Transitions to
//     StateHalfOpen after a configured cooling timeout.
//   - StateHalfOpen: Allows a limited number of probe requests. Transitions back
//     to StateClosed on success or back to StateOpen on failure.
type State int

const (
	// StateClosed allows all requests to pass.
	StateClosed State = iota
	// StateHalfOpen allows limited probing requests.
	StateHalfOpen
	// StateOpen rejects all requests immediately.
	StateOpen
)

// String returns a human-readable representation of the state.
func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateHalfOpen:
		return "half-open"
	case StateOpen:
		return "open"
	default:
		return fmt.Sprintf("unknown state: %d", s)
	}
}
