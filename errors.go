package distbreak

import "errors"

var (
	// ErrOpenState is returned when a request is rejected because the
	// circuit breaker is in the Open state.
	ErrOpenState = errors.New("circuit breaker is open")

	// ErrTooManyRequests is returned in HalfOpen state when the number of
	// concurrent probe requests exceeds MaxRequests.
	ErrTooManyRequests = errors.New("too many requests")
)
