package pool

import (
	"sync/atomic"
	"unsafe"
)

type shard[T any] struct {
	ring []unsafe.Pointer
	cap  uint32
	mask uint32

	head atomic.Uint32
	_    [7]uint32

	tail atomic.Uint32
	_    [15]uint32
}

func (s *shard[T]) init(cap uint32) {
	s.cap = cap
	s.mask = cap - 1
	s.ring = make([]unsafe.Pointer, cap)
}

func (s *shard[T]) get() *T {
	for {
		head := s.head.Load()
		tail := s.tail.Load()
		if head == tail {
			return nil
		}
		if !s.head.CompareAndSwap(head, head+1) {
			continue
		}
		idx := head & s.mask
		for {
			p := atomic.LoadPointer(&s.ring[idx])
			if p != nil && atomic.CompareAndSwapPointer(&s.ring[idx], p, nil) {
				return (*T)(p)
			}
			// slot was already consumed by a concurrent get, shouldn't happen
			// but spin briefly in case of rare interleaving
			if p == nil {
				return nil
			}
		}
	}
}

func (s *shard[T]) put(obj *T) bool {
	for {
		tail := s.tail.Load()
		head := s.head.Load()
		if tail-head >= s.cap {
			return false
		}
		if !s.tail.CompareAndSwap(tail, tail+1) {
			continue
		}
		idx := tail & s.mask
		atomic.StorePointer(&s.ring[idx], unsafe.Pointer(obj))
		return true
	}
}
