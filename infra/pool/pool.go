package pool

import (
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"
)

// Resetter defines the interface that pooled objects must implement to be reset before being reused.
type Resetter interface {
	Reset()
}

// Option defines a functional option for configuring the Pool.
type Option[T any, PT interface {
	*T
	Resetter
}] func(*Pool[T, PT])

// WithCapacity sets the capacity of each shard in the pool.
func WithCapacity[T any, PT interface {
	*T
	Resetter
}](cap int) Option[T, PT] {
	return func(p *Pool[T, PT]) { p.capacity = uint64(cap) }
}

// WithShards sets the number of shards in the pool.
func WithShards[T any, PT interface {
	*T
	Resetter
}](n int) Option[T, PT] {
	return func(p *Pool[T, PT]) { p.numShards = uint64(n) }
}

// Pool is a high-performance, sharded object pool designed to minimize contention and false sharing.
type Pool[T any, PT interface {
	*T
	Resetter
}] struct {
	shards    []shard[T]
	numShards uint64
	capacity  uint64
	mask      uint64
	local     []localSlot[T]
	victim    sync.Pool
}

type localSlot[T any] struct {
	_   [8]uint64
	obj unsafe.Pointer
	_   [7]uint64
}

var globalEntropy uint64 = 0xa0761d6478bd642f

//go:nosplit
func (p *Pool[T, PT]) homeShard(obj *T) uint64 {
	return uint64(uintptr(unsafe.Pointer(obj))) & p.mask
}

//go:nosplit
func (p *Pool[T, PT]) stealRoute() uint64 {
	var stkVar uint64
	stkAddr := uint64(uintptr(unsafe.Pointer(&stkVar)))
	globalInc := atomic.AddUint64(&globalEntropy, 0x9e3779b97f4a7c15)
	state := stkAddr ^ globalInc
	state += 0xa0761d6478bd642f
	hi, _ := bits.Mul64(state, state^0xe7037ed1a0b428db)
	return hi & p.mask
}

// NewPool creates a new Pool with the given options.
func NewPool[T any, PT interface {
	*T
	Resetter
}](opts ...Option[T, PT]) *Pool[T, PT] {
	ncpu := runtime.GOMAXPROCS(0)
	shardsNum := 1
	for shardsNum < ncpu*2 {
		shardsNum <<= 1
	}

	p := &Pool[T, PT]{
		numShards: uint64(shardsNum),
		capacity:  256,
	}
	for _, opt := range opts {
		opt(p)
	}

	if p.numShards == 0 || (p.numShards&(p.numShards-1)) != 0 {
		panic("pool: numShards must be a power of two")
	}
	if p.capacity == 0 || (p.capacity&(p.capacity-1)) != 0 {
		panic("pool: capacity must be a power of two")
	}

	p.mask = p.numShards - 1
	p.local = make([]localSlot[T], runtime.GOMAXPROCS(0))
	p.victim = sync.Pool{
		New: func() any {
			obj := new(T)
			PT(obj).Reset()
			return obj
		},
	}

	p.shards = make([]shard[T], p.numShards)
	for i := range p.shards {
		p.shards[i].init(p.capacity)
	}
	return p
}

const stealAttempts = 3

func (p *Pool[T, PT]) Get() *T {
	pid := runtime_procPin()
	slot := &p.local[pid]
	if slot.obj != nil {
		obj := (*T)(slot.obj)
		slot.obj = nil
		runtime_procUnpin()
		return obj
	}
	runtime_procUnpin()

	idx := p.stealRoute()

	if obj := p.shards[idx].get(); obj != nil {
		return obj
	}

	for i := uint64(1); i <= stealAttempts; i++ {
		stealIdx := (idx + i) & p.mask
		if obj := p.shards[stealIdx].get(); obj != nil {
			return obj
		}
	}

	return p.victim.Get().(*T)
}

func (p *Pool[T, PT]) Put(obj *T) {
	PT(obj).Reset()

	pid := runtime_procPin()
	slot := &p.local[pid]
	if slot.obj == nil {
		slot.obj = unsafe.Pointer(obj)
		runtime_procUnpin()
		return
	}
	runtime_procUnpin()

	idx := p.homeShard(obj)
	if p.shards[idx].put(obj) {
		return
	}
	p.victim.Put(obj)
}
