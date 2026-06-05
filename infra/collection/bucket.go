package collection

import "lgo/infra/mathx"

// Bucketer 定义了一个接口，用于在 Breaker 平台中收集和计算请求结果的指标
type Bucketer[T Numerical] interface {
	Add(value T)
	Reset()
}

type (
	// Numerical is the interface that restricts the numerical type.
	Numerical = mathx.Numerical

	// Bucket 是一个简单的计数器，用于在 Breaker 平台中统计请求结果的总和和次数
	Bucket[T Numerical] struct {
		Sum   T
		Count int64
	}
)

func (b *Bucket[T]) Add(v T) {
	b.Sum += v
	b.Count++
}

func (b *Bucket[T]) Reset() {
	b.Sum = 0
	b.Count = 0
}
