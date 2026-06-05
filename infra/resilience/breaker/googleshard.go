package breaker

import (
	"context"
	"sync/atomic"
	"time"
)

// SREBreaker 实现 Breaker[T] 接口
type SREBreaker[T any] struct {
	shards    []sreShard
	shardMask uint32
	k         float64
	minReqs   uint64
	windowSec int64
	lastReset int64
}

type sreShard struct {
	_        [8]uint64 // Padding 防伪共享
	requests uint64
	accepts  uint64
	_        [8]uint64
}

// NewSREBreaker 实例化
func NewSREBreaker[T any](shardCount int, k float64, minReqs uint64) Breaker[T] {
	size := 1
	for size < shardCount {
		size <<= 1
	}
	return &SREBreaker[T]{
		shards:    make([]sreShard, size),
		shardMask: uint32(size - 1),
		k:         k,
		minReqs:   minReqs,
		windowSec: 1, // 1秒极速滑动
		lastReset: time.Now().Unix(),
	}
}

func (b *SREBreaker[T]) shouldDrop() bool {
	now := time.Now().Unix()
	if now-atomic.LoadInt64(&b.lastReset) >= b.windowSec {
		if atomic.CompareAndSwapInt64(&b.lastReset, atomic.LoadInt64(&b.lastReset), now) {
			for i := 0; i < len(b.shards); i++ {
				atomic.StoreUint64(&b.shards[i].requests, 0)
				atomic.StoreUint64(&b.shards[i].accepts, 0)
			}
		}
	}

	var totalReqs, totalAccepts uint64
	for i := 0; i < len(b.shards); i++ {
		totalReqs += atomic.LoadUint64(&b.shards[i].requests)
		totalAccepts += atomic.LoadUint64(&b.shards[i].accepts)
	}

	if totalReqs < b.minReqs {
		return false
	}
	if float64(totalReqs) <= b.k*float64(totalAccepts) {
		return false
	}

	dropProb := (float64(totalReqs) - b.k*float64(totalAccepts)) / (float64(totalReqs) + 1.0)
	return float64(fastrand())/float64(4294967295) < dropProb
}

// Execute 接入标准能力平台接口
func (b *SREBreaker[T]) Execute(ctx context.Context, timeout time.Duration, biz BizTask[T], fallback FallbackTask[T]) (T, error) {
	shardIdx := fastrand() & b.shardMask
	hooks := sreExecHooks[T]{
		breaker:  b,
		shardIdx: shardIdx,
	}
	return executeWithFallback(ctx, timeout, hooks, biz, fallback)
}

type sreExecHooks[T any] struct {
	breaker  *SREBreaker[T]
	shardIdx uint32
}

func (h sreExecHooks[T]) shouldDrop() bool {
	return h.breaker.shouldDrop()
}

func (h sreExecHooks[T]) onRequest() {
	atomic.AddUint64(&h.breaker.shards[h.shardIdx].requests, 1)
}

func (h sreExecHooks[T]) onAccept() {
	atomic.AddUint64(&h.breaker.shards[h.shardIdx].accepts, 1)
}
