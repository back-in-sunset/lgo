package pool

import "sync/atomic"

type shard[T any] struct {
    ring     []*T
    cap      uint32
    mask     uint32
    head     atomic.Uint32
    tail     atomic.Uint32
    _        [8]uint64 // false sharing padding
}

func (s *shard[T]) init(cap uint32) {
    s.cap = cap
    s.mask = cap - 1
    s.ring = make([]*T, cap)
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
        obj := s.ring[idx]
        s.ring[idx] = nil
        return obj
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
        s.ring[tail&s.mask] = obj
        return true
    }
}