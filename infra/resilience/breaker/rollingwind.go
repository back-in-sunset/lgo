package breaker

import (
	"context"
	"sync/atomic"
	"time"
)

const (
	windowSize       = 10  // 将 1 秒滑动窗口切分为 10 个桶（每桶 100ms）
	bucketDurationMs = 100 // 每个桶的时间跨度：100毫秒
)

// bucket 核心滑动计数桶
type bucket struct {
	requests uint64 // 尝试请求数
	accepts  uint64 // 下游成功数
	timeTag  int64  // 该桶当前绑定的 100ms 绝对时间戳
}

// WindowShard 独立分片窗口，消除跨核心 Cache Line 伪共享问题
type WindowShard struct {
	_       [8]uint64          // 前置内存对齐 Padding
	buckets [windowSize]bucket // 环形时间窗口桶数组
	_       [8]uint64          // 后置内存对齐 Padding
}

// RollingSREBreaker 实现秒级精准滑动的无锁自适应熔断器
type RollingSREBreaker[T any] struct {
	shards    []WindowShard
	shardMask uint32
	k         float64 // SRE 敏感度常数（ADX 推荐 1.5 - 2.0）
	minReqs   uint64  // 触发熔断计算的低保线
}

// NewADXRollingSREBreaker 实例化秒级滑动窗口熔断器
func NewADXRollingSREBreaker[T any](shardCount int, k float64, minReqs uint64) Breaker[T] {
	size := 1
	for size < shardCount {
		size <<= 1
	}
	return &RollingSREBreaker[T]{
		shards:    make([]WindowShard, size),
		shardMask: uint32(size - 1),
		k:         k,
		minReqs:   minReqs,
	}
}

// getBucket 获取当前时间对应的桶，并进行 Lazy 无锁清理
func (b *RollingSREBreaker[T]) getBucket(shardIdx uint32, nowMs int64) *bucket {
	// 1. 计算当前的 100ms 绝对周期标号
	currentTag := nowMs / bucketDurationMs
	// 2. 映射到环形数组的索引 (0 - 9)
	bucketIdx := currentTag % windowSize

	targetBucket := &b.shards[shardIdx].buckets[bucketIdx]

	// 3. 检查桶的时间标签。如果标签不一致，说明该桶还停留在“上一秒”，需要立刻 Lazy 重置
	oldTag := atomic.LoadInt64(&targetBucket.timeTag)
	if oldTag != currentTag {
		// 利用 CAS 争夺清空该桶的特权，防并发写冲突
		if atomic.CompareAndSwapInt64(&targetBucket.timeTag, oldTag, currentTag) {
			atomic.StoreUint64(&targetBucket.requests, 0)
			atomic.StoreUint64(&targetBucket.accepts, 0)
		}
	}

	return targetBucket
}

// shouldDrop 收集过去 1 秒内所有有效桶的统计值，进行自适应摇号拦截
func (b *RollingSREBreaker[T]) shouldDrop(nowMs int64) bool {
	currentTag := nowMs / bucketDurationMs
	var totalReqs, totalAccepts uint64

	// 遍历所有并发 Shard 隔离桶
	for s := 0; s < len(b.shards); s++ {
		// 收集该 Shard 下，过去 10 个桶中尚未过期的、属于最近 1 秒内的有效数据
		for i := 0; i < windowSize; i++ {
			bt := &b.shards[s].buckets[i]
			tag := atomic.LoadInt64(&bt.timeTag)

			// 只有处于当前时间向前倒推 1 秒之内的桶（即 tag 在 [currentTag-9, currentTag] 之间）才算数
			if tag <= currentTag && tag > currentTag-windowSize {
				totalReqs += atomic.LoadUint64(&bt.requests)
				totalAccepts += atomic.LoadUint64(&bt.accepts)
			}
		}
	}

	// 触发熔断计算的基础低保判断
	if totalReqs < b.minReqs {
		return false
	}

	// SRE 概率判定公式
	if float64(totalReqs) <= b.k*float64(totalAccepts) {
		return false
	}

	dropProb := (float64(totalReqs) - b.k*float64(totalAccepts)) / (float64(totalReqs) + 1.0)
	return float64(fastrand())/float64(4294967295) < dropProb
}

// Execute 广告级毫秒线闭环执行引擎
func (b *RollingSREBreaker[T]) Execute(ctx context.Context, timeout time.Duration, biz BizTask[T], fallback FallbackTask[T]) (T, error) {
	nowMs := time.Now().UnixMilli()
	shardIdx := fastrand() & b.shardMask
	currentBucket := b.getBucket(shardIdx, nowMs)
	hooks := rollingExecHooks[T]{
		breaker: b,
		nowMs:   nowMs,
		bucket:  currentBucket,
	}
	return executeWithFallback(ctx, timeout, hooks, biz, fallback)
}

type rollingExecHooks[T any] struct {
	breaker *RollingSREBreaker[T]
	nowMs   int64
	bucket  *bucket
}

func (h rollingExecHooks[T]) shouldDrop() bool {
	return h.breaker.shouldDrop(h.nowMs)
}

func (h rollingExecHooks[T]) onRequest() {
	atomic.AddUint64(&h.bucket.requests, 1)
}

func (h rollingExecHooks[T]) onAccept() {
	atomic.AddUint64(&h.bucket.accepts, 1)
}
