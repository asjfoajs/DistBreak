# DistBreak

[中文文档](./README_zh.md)

DistBreak is a high-performance, distributed circuit breaker for Go, backed by Redis. It is designed to protect your services from cascading failures in a distributed environment while maintaining strict consistency and atomicity using Lua-driven sliding windows.

## Why DistBreak?

DistBreak is heavily inspired by the design of [sony/gobreaker](https://github.com/sony/gobreaker), following its idiomatic API and state machine logic. However, DistBreak addresses several limitations of `gobreaker` and other simple circuit breakers:

- **Distributed vs. Local State**: `gobreaker` maintains state in local memory. In a cluster with 100 instances, each instance trips independently, leading to "stampeding" where every instance must fail before the service is fully protected. **DistBreak** synchronizes state across the entire cluster via Redis.
- **Atomic Sliding Window**: Unlike many simple Redis-based implementations that use fixed-window counters (leading to spikes at boundaries), DistBreak implements a true **Lua-driven Sliding Window** with lazy bucket rotation.
- **Race Condition Protection (CAS)**: In distributed environments, a common issue is stale results (from a slow request) polluting a new state. DistBreak solves this using a **Generation/CAS (Compare-And-Swap)** mechanism, ensuring that results are only recorded if the state hasn't changed since the request started.
- **Modern Go Support**: Built with **Go Generics**, providing better type safety and cleaner code than older libraries using `interface{}`.

## Features

- **Distributed Consistency**: State is shared across all instances via Redis.
- **Atomic Operations**: State transitions and rolling counts are handled by Lua scripts to ensure atomicity and prevent race conditions.
- **True Sliding Window**: Implements a precise sliding window with configurable buckets for smooth rate evaluation.
- **Decoupled Architecture**: Clean separation between core circuit breaker logic and the storage backend (Store interface).
- **Customizable**: Flexible configuration for failure thresholds, timeouts, probe limits, and custom success/failure evaluation.
- **Context Aware**: Full support for Go's `context` for cancellation and timeouts.
- **Panic Safety**: Automatically catches panics in protected calls and records them as failures.

## Installation

```bash
go get github.com/distbreak/distbreak
```

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/distbreak/distbreak"
	"github.com/distbreak/distbreak/store/redis"
	rdb "github.com/redis/go-redis/v9"
)

func main() {
	// 1. Setup Redis client
	client := rdb.NewClient(&rdb.Options{
		Addr: "localhost:6379",
	})

	// 2. Define settings
	settings := distbreak.Settings{
		Name:             "my-service",
		FailureThreshold: 5,               // Trip after 5 consecutive failures
		Timeout:          10 * time.Second, // Wait 10s before probing
		MaxRequests:      3,                // Allow 3 probe requests in Half-Open state
		Interval:         60 * time.Second, // Rolling window size
		BucketPeriod:     10 * time.Second, // 6 buckets (60s / 10s)
	}

	// 3. Create Store and CircuitBreaker
	store := redis.NewRedisStore(client, settings)
	cb := distbreak.NewCircuitBreaker[string](settings, store)

	// 4. Execute protected call
	result, err := cb.Execute(func() (string, error) {
		// Your business logic here
		return "Hello DistBreak", nil
	})

	if err != nil {
		if errors.Is(err, distbreak.ErrOpenState) {
			fmt.Println("Circuit breaker is OPEN!")
		} else {
			fmt.Printf("Request failed: %v\n", err)
		}
		return
	}

	fmt.Println(result)
}
```

## Architecture

DistBreak uses a **Two-Phase Protocol**:

1.  **Allow Phase**: Before executing the request, `Allow()` is called. In one atomic Lua step, the store:
    - Checks the current state.
    - Rotates the sliding window buckets (Lazy Rotation).
    - Decides if the request is allowed.
    - Increments the generation if a state transition occurs (e.g., Open -> Half-Open).
2.  **Record Phase**: After execution, `RecordSuccess()` or `RecordFailure()` is called with a **Generation Token**.
    - If the current generation in Redis matches the token (CAS), the result is recorded.
    - If they don't match, the result is discarded (preventing stale updates from polluting new states).

## Configuration

| Setting | Type | Description |
| :--- | :--- | :--- |
| `Name` | `string` | Unique identifier. Used as Redis key prefix. |
| `FailureThreshold` | `uint32` | Max consecutive failures before tripping. Default: 5. |
| `Timeout` | `time.Duration` | Duration of the Open state. Default: 60s. |
| `MaxRequests` | `uint32` | Requests allowed in Half-Open state. Default: 1. |
| `Interval` | `time.Duration` | Rolling window duration for stats. |
| `BucketPeriod` | `time.Duration` | Duration per bucket (Interval / BucketPeriod = Buckets). |
| `ReadyToTrip` | `func(Counts) bool` | Custom logic to decide when to trip. |
| `IsSuccessful` | `func(error) bool` | Custom error evaluation. |
| `OnStateChange` | `func(name, from, to)` | Callback for state transitions. |

## License

MIT License. See [LICENSE](LICENSE) for details.
