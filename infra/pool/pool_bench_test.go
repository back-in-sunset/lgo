package pool

import (
	"math/big"
	"runtime"
	"sync"
	"testing"
	"time"
)

// ============================================================================
// 1. 定义完全符合泛型接口要求的包裹结构体
// ============================================================================

// 模拟一个复杂的 ADX 广告请求核心内容
type AdRequestPayload struct {
	ID          string
	ImpID       string
	BidFloor    float64
	DeviceOS    string
	GeoCountry  string
	CachedSlots []byte
}

// 包装一层，让包装体作为【值类型】直接实现 Resetter 接口
// 这样在 Pool 内部 new(MockAdRequest) 时得到的就是 *MockAdRequest，完美契合你的源码逻辑！
type MockAdRequest struct {
	AdRequestPayload // 内嵌核心数据
}

// 包装体的 Reset 方法（使用指针接收者，但它本身作为泛型值参数传入）
func (m *MockAdRequest) Reset() {
	m.ID = ""
	m.ImpID = ""
	m.BidFloor = 0
	m.DeviceOS = ""
	m.GeoCountry = ""
	if m.CachedSlots != nil {
		m.CachedSlots = m.CachedSlots[:0]
	}
}

// ============================================================================
// 2. 模拟生产环境的背景环境与业务逻辑
// ============================================================================

// 启动背景高频 GC 轰炸。模拟真实 ADX 生产环境大盘在百万 QPS 下引发的高频 GC 震荡。
func startBackgroundGCHammer(stopChan chan struct{}) {
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond) // 每 50ms 强行触发一次 GC
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				runtime.GC()
			case <-stopChan:
				return
			}
		}
	}()
}

// 模拟真实的 ADX 广告出价业务链路耗时
func simulateADXPipeline(obj *MockAdRequest) {
	obj.ID = "req-1029384756"
	obj.ImpID = "imp-001"
	obj.BidFloor = 1.5
	obj.DeviceOS = "iOS"
	obj.GeoCountry = "CN"

	if obj.CachedSlots == nil {
		obj.CachedSlots = make([]byte, 0, 1024)
	}
	obj.CachedSlots = append(obj.CachedSlots, []byte("ad_slot_data_heavy_load")...)

	// 模拟 20 微秒 (20µs) 的 CPU 密集计算与挂起微延迟
	start := time.Now()
	for time.Since(start) < 20*time.Microsecond {
		_ = big.NewInt(100).Mod(big.NewInt(100), big.NewInt(3))
	}
}

// ============================================================================
// 3. 压测官方 sync.Pool 的表现
// ============================================================================
func BenchmarkRealEnv_SyncPool(b *testing.B) {
	syncPool := sync.Pool{
		New: func() any {
			return new(MockAdRequest)
		},
	}

	stopGC := make(chan struct{})
	startBackgroundGCHammer(stopGC)
	defer close(stopGC)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			obj := syncPool.Get().(*MockAdRequest)

			simulateADXPipeline(obj)

			obj.Reset()
			syncPool.Put(obj)
		}
	})
}

// ============================================================================
// 4. 压测自研无锁分片池的表现（完美编译通过版）
// ============================================================================
func BenchmarkRealEnv_ShardedPool(b *testing.B) {
	// 【关键修正】：传入值类型 MockAdRequest！
	// 这样你的源码内部执行 p.victim 初始化中的 `obj := new(T)` 会得到 `*MockAdRequest`
	// 完美满足类型转换 `resetter.(Resetter).Reset()`，不会再有双重指针的问题！
	shardedPool := NewPool(
		WithCapacity[MockAdRequest, *MockAdRequest](512),
	)

	stopGC := make(chan struct{})
	startBackgroundGCHammer(stopGC)
	defer close(stopGC)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			// 从池子里捞出 *MockAdRequest
			obj := shardedPool.Get()

			// 防御性实例化检查（确保底层分片槽位分配正确）
			if obj == nil {
				obj = new(MockAdRequest)
			}

			// 真实业务消费
			simulateADXPipeline(obj)

			// 放回池子（你的分片池内部会自动调用 obj.Reset()）
			shardedPool.Put(obj)
		}
	})
}
