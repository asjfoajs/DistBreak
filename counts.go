package distbreak

// Counts holds a snapshot of the circuit breaker's rolling window counters.
// These are aggregated from the time-bucketed data stored in Redis.
type Counts struct {
	Requests             uint32
	TotalFailures        uint32
	TotalSuccesses       uint32
	TotalExclusions      uint32
	ConsecutiveSuccesses uint32
	ConsecutiveFailures  uint32
	HalfOpenRequests     uint32
}

// AllowResult is returned by Store.Allow, containing the decision and context
// needed for the subsequent Record* call.
type AllowResult struct {
	Allowed    bool
	Generation uint64
	State      State
	PrevState  State
}

// RecordResult is returned by Store.RecordSuccess and Store.RecordFailure,
// indicating whether the record was applied (generation match) and a snapshot
// of the current counts for the caller to evaluate state transitions.
type RecordResult struct {
	Applied bool
	Counts  Counts
}
