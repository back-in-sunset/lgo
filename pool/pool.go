package pool

import (
	"runtime"
	"sync"
)

type Resetter interface {
	Reset()
}

type Option[T any] func(*Pool[T])

func WithCapacity[T any](cap int) Option[T] {
	return func(p *Pool[T]) { p.capacity = uint32(cap) }
}

func WithShards[T any](n int) Option[T] {
	return func(p *Pool[T]) { p.numShards = uint32(n) }
}

type Pool[T any] struct {
	shards    []shard[T]
	numShards uint32
	capacity  uint32
	victim    sync.Pool
}

func NewPool[T Resetter](opts ...Option[T]) *Pool[T] {
	p := &Pool[T]{
		numShards: uint32(runtime.GOMAXPROCS(0)),
		capacity:  256,
	}
	p.victim = sync.Pool{
		New: func() any {
			obj := new(T)
			resetter := (any)(obj)
			resetter.(Resetter).Reset()
			return obj
		},
	}
	for _, opt := range opts {
		opt(p)
	}
	if p.numShards == 0 {
		panic("pool: shards must be > 0")
	}
	if p.capacity == 0 || (p.capacity&(p.capacity-1)) != 0 {
		panic("pool: capacity must be a power of two")
	}
	p.shards = make([]shard[T], p.numShards)
	for i := range p.shards {
		p.shards[i].init(p.capacity)
	}
	return p
}

func (p *Pool[T]) Get() *T {
	idx := globalRandShard(p.numShards)
	if obj := p.shards[idx].get(); obj != nil {
		(any)(obj).(Resetter).Reset()
		return obj
	}
	if obj, ok := p.victim.Get().(*T); ok {
		(any)(obj).(Resetter).Reset()
		return obj
	}
	obj := new(T)
	(any)(obj).(Resetter).Reset()
	return obj
}

func (p *Pool[T]) Put(obj *T) {
	idx := globalRandShard(p.numShards)
	if p.shards[idx].put(obj) {
		return
	}
	p.victim.Put(obj)
}
