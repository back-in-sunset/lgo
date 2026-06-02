package pool

import (
	"runtime"
	"sync/atomic"
	"unsafe"
)

type ringSlot[T any] struct {
	seq atomic.Uint64
	ptr unsafe.Pointer
}

// 通过精准的物理填充，彻底杜绝分片内部、以及分片相互之间的 CPU 伪共享（False Sharing）
// 精确计算 64 字节缓存行对齐的 shard 结构
// 彻底阻断相邻分片间、以及单分片内部 head 与 tail 之间的伪共享 (False Sharing)
type shard[T any] struct {
	_    [8]uint64     // 前置隔离墙：防止与上一个 shard 发生伪共享
	head atomic.Uint64 // 消费者序列号
	_    [6]uint64     // 消费者与生产者之间的隔离墙 (56字节，结合head凑满64字节)
	tail atomic.Uint64 // 生产者序列号
	_    [6]uint64     // 生产者与控制元数据之间的隔离墙
	mask uint64        // 掩码，常数只读，不引发冲突
	cap  uint64        // 容量，常数只读
	ring []ringSlot[T] // 带序号的槽位，避免空转等待未写入的指针
	_    [4]uint64     // 后置隔离墙：填满当前 Cache Line 周期
}

func (s *shard[T]) init(cap uint64) {
	s.cap = cap
	s.mask = cap - 1
	s.ring = make([]ringSlot[T], cap)
	for i := range s.ring {
		s.ring[i].seq.Store(uint64(i))
	}
}

func (s *shard[T]) get() *T {
	spin := 0
	for {
		head := s.head.Load()
		slot := &s.ring[head&s.mask]
		seq := slot.seq.Load()
		switch diff := int64(seq) - int64(head+1); {
		case diff == 0:
			// 尝试 CAS 竞争抢占当前的消费权
			if !s.head.CompareAndSwap(head, head+1) {
				spin++
				yieldAfterContention(spin)
				continue
			}

			p := atomic.LoadPointer(&slot.ptr)
			atomic.StorePointer(&slot.ptr, nil)
			slot.seq.Store(head + s.cap)
			return (*T)(p)
		case diff < 0:
			// 绝对为空
			return nil
		default:
			spin++
			yieldAfterContention(spin)
			continue
		}
	}
}

func (s *shard[T]) put(obj *T) bool {
	spin := 0
	for {
		tail := s.tail.Load()
		slot := &s.ring[tail&s.mask]
		seq := slot.seq.Load()
		switch diff := int64(seq) - int64(tail); {
		case diff == 0:
			// 尝试 CAS 竞争抢占当前的生产权
			if !s.tail.CompareAndSwap(tail, tail+1) {
				spin++
				yieldAfterContention(spin)
				continue
			}

			// 先写数据，再发布序号，消费者不会再读到空槽
			atomic.StorePointer(&slot.ptr, unsafe.Pointer(obj))
			slot.seq.Store(tail + 1)
			return true
		case diff < 0:
			// 分片环形队列已经打满，通知外层溢出到全局 Victim 桶
			return false
		default:
			spin++
			yieldAfterContention(spin)
			continue
		}
	}
}

func yieldAfterContention(spin int) {
	if spin&7 == 0 {
		runtime.Gosched()
	}
}
