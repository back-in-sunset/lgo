package breaker

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrCircuitOpen 预定义的核心错误类型，供 Breaker 平台统一使用和识别
	ErrCircuitOpen = errors.New("breaker platform: circuit is open/dropped")
	// ErrExecutionTimeout 业务执行超时错误，Breaker 平台在 Execute 中遇到任务执行超过 deadline 时返回
	ErrExecutionTimeout = errors.New("breaker platform: execution exceeded deadline")
)

// BizTask 定义了真正的业务执行体（例如：向特定 DSP 发起 RPC 请求）
type BizTask[T any] func() (T, error)

// FallbackTask 定义了熔断或超时后的降级执行体（例如：从本地低保广告池捞出默认广告）
type FallbackTask[T any] func() (T, error)

// Breaker 工业级分布式/单机断路器核心平台接口
type Breaker[T any] interface {
	// Execute 闭环包装：集熔断拦截、强超时中断、成功/失败指标收集、Fallback 降级于一体
	// timeout: 该任务被允许执行的最大时限（ADX 核心生死线，如 20ms）
	Execute(ctx context.Context, timeout time.Duration, biz BizTask[T], fallback FallbackTask[T]) (T, error)
}
