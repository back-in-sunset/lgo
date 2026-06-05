package collection

import "time"

// RollingWindow 是一个固定大小的环形窗口，用于在 Breaker 平台中收集和计算最近 N 次请求的成功/失败指标
type RollingWindow[T Numerical, B Bucketer[T]] struct {
	ignoreCurrent bool
	size          int
	windows       *window[T, B]
	offset        int
	lastTime      time.Duration
	interval      time.Duration
}

// RollingWindowOption 定义了一个函数类型，用于配置 RollingWindow 的选项，例如窗口大小、桶的类型等
type RollingWindowOption[T Numerical, B Bucketer[T]] func(*RollingWindow[T, B])

type window[T Numerical, B Bucketer[T]] struct {
	buckets []B
	size    int
}

func newWindow[T Numerical, B Bucketer[T]](newBucket func() B, size int) *window[T, B] {
	buckets := make([]B, size)
	for i := 0; i < size; i++ {
		buckets[i] = newBucket()
	}
	return &window[T, B]{
		buckets: buckets,
		size:    size,
	}
}

// NewRollingWindow 创建一个新的 RollingWindow 实例，size 参数指定窗口的大小（即要收集的最近 N 次请求）
func NewRollingWindow[T Numerical, B Bucketer[T]](newBucket func() B,
	size int,
	interval time.Duration,
	opts ...RollingWindowOption[T, B]) *RollingWindow[T, B] {
	if size < 1 {
		panic("size must be greater than 0")
	}

	w := &RollingWindow[T, B]{
		windows:  newWindow(newBucket, size),
		size:     size,
		interval: interval,
		lastTime: time.Since(time.Unix(0, 0)),
	}

	for _, opt := range opts {
		opt(w)
	}

	return w
}

// Add 将一个新的请求结果（成功或失败）添加到窗口中，并更新相关的统计数据
func (rw *RollingWindow[T, B]) Add(v T) {

}

func (rw *RollingWindow[T, B]) Reduce(fn func(b B)) {

}

func (rw *RollingWindow[T, B]) Reset() {

}

func (rw *RollingWindow[T, B]) spin() {

}

func (rw *RollingWindow[T, B]) updateOffset() {

}
