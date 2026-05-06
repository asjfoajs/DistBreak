# DistBreak

[English Documentation](./README.md)

DistBreak 是一个专为 Go 语言设计的高性能、分布式熔断器。它利用 Redis 和 Lua 脚本实现的滑动窗口机制，确保在分布式环境下状态切换的原子性与数据的一致性。

## 为什么选择 DistBreak？

DistBreak 在设计上深度参考了 [sony/gobreaker](https://github.com/sony/gobreaker) 的 API 设计和状态机逻辑。但在分布式环境下，DistBreak 解决了 `gobreaker` 及其他简单实现的一些关键痛点：

- **分布式状态 vs 局部状态**: `gobreaker` 将状态存储在本地内存中。在拥有 100 个实例的集群中，每个实例都会独立触发熔断，这意味着下游服务故障时，100 个实例可能都要各自“踩坑”一遍。**DistBreak** 通过 Redis 实现全局状态同步，一人探测，全端熔断。
- **Lua 驱动的原子滑动窗口**: 许多简单的 Redis 熔断实现采用固定窗口（Fixed Window）计数，这会导致窗口切换时的流量突刺。DistBreak 在 Lua 脚本内实现了**延迟轮转的时间分桶滑动窗口**，确保统计平滑且绝对原子。
- **并发竞态保护 (CAS)**: 在分布式场景中，慢请求的延迟响应可能会污染新世代的状态。DistBreak 引入了 **世代令牌 (Generation) 与 CAS (Compare-And-Swap) 机制**，确保只有在状态未发生变更的情况下才记录结果，彻底解决脏数据问题。
- **原生泛型支持**: 基于 **Go Generics** 构建，相比使用 `interface{}` 的旧款库，提供了更好的类型安全性和代码简洁度。

## 特性

- **分布式一致性**: 通过 Redis 共享状态，适用于多实例部署的微服务架构。
- **原子操作**: 状态转换和滑动窗口计数完全由 Lua 脚本驱动，消除并发竞态。
- **真实滑动窗口**: 实现精细的时间分桶（Buckets），提供平滑的故障率评估。
- **解耦架构**: 核心逻辑与存储后端（Store 接口）完全解耦，易于扩展。
- **高度可定制**: 支持自定义熔断阈值、冷却时间、探测上限以及成功/失败判定逻辑。
- **Context 支持**: 完美集成 Go 标准库 `context`，支持超时与取消。
- **Panic 保护**: 自动捕获受保护调用中的 panic，并将其记录为失败，防止程序崩溃。

## 安装

```bash
go get github.com/distbreak/distbreak
```

## 快速上手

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
	// 1. 初始化 Redis 客户端
	client := rdb.NewClient(&rdb.Options{
		Addr: "localhost:6379",
	})

	// 2. 配置设置
	settings := distbreak.Settings{
		Name:             "my-service",
		FailureThreshold: 5,               // 连续失败 5 次即熔断
		Timeout:          10 * time.Second, // 熔断后冷却 10 秒
		MaxRequests:      3,                // 半开状态下允许 3 个探测请求
		Interval:         60 * time.Second, // 滑动窗口总长度
		BucketPeriod:     10 * time.Second, // 每 10 秒一个桶（共 6 个桶）
	}

	// 3. 创建存储实例和熔断器
	store := redis.NewRedisStore(client, settings)
	cb := distbreak.NewCircuitBreaker[string](settings, store)

	// 4. 执行受保护的调用
	result, err := cb.Execute(func() (string, error) {
		// 在此处编写业务逻辑
		return "Hello DistBreak", nil
	})

	if err != nil {
		if errors.Is(err, distbreak.ErrOpenState) {
			fmt.Println("熔断器已打开 (OPEN)!")
		} else {
			fmt.Printf("请求失败: %v\n", err)
		}
		return
	}

	fmt.Println(result)
}
```

## 核心架构

DistBreak 采用 **两阶段协议**：

1.  **Allow 阶段**：执行请求前调用 `Allow()`。在原子化的 Lua 脚本中，存储后端会：
    - 检查当前状态。
    - 推进滑动窗口并清理过期桶（延迟轮转）。
    - 决定请求是否放行。
    - 如果发生状态转换（如 Open -> Half-Open），则递增世代号（Generation）。
2.  **Record 阶段**：执行结束后，调用 `RecordSuccess()` 或 `RecordFailure()` 并携带 **世代令牌 (Generation Token)**。
    - 只有当 Redis 中的世代号与令牌匹配时（CAS），记录才会被应用。
    - 这样可以防止旧世代的迟到响应污染新世代的统计数据。

## 配置项

| 配置项 | 类型 | 描述 |
| :--- | :--- | :--- |
| `Name` | `string` | 熔断器唯一标识，用作 Redis Key 前缀。 |
| `FailureThreshold` | `uint32` | 触发熔断的最大连续失败次数。默认值：5。 |
| `Timeout` | `time.Duration` | 熔断器开启状态的持续时间。默认值：60s。 |
| `MaxRequests` | `uint32` | 半开状态下允许的探测请求数。默认值：1。 |
| `Interval` | `time.Duration` | 统计数据的滚动窗口总时长。 |
| `BucketPeriod` | `time.Duration` | 每个桶的时长（Interval / BucketPeriod = 桶数）。 |
| `ReadyToTrip` | `func(Counts) bool` | 自定义熔断判断逻辑。 |
| `IsSuccessful` | `func(error) bool` | 自定义错误判定逻辑（哪些错误算成功）。 |
| `OnStateChange` | `func(name, from, to)` | 状态切换时的回调函数。 |

## 开源协议

MIT License. 详见 [LICENSE](LICENSE) 文件。
