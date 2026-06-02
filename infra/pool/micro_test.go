package pool

import (
	"sync"
	"testing"
)

type microObj struct {
	Data [64]byte
}

func (m *microObj) Reset() {
	m.Data = [64]byte{}
}

func BenchmarkMicro_ShardedPool(b *testing.B) {
	p := NewPool[microObj]()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			obj := p.Get()
			p.Put(obj)
		}
	})
}

func BenchmarkMicro_SyncPool(b *testing.B) {
	var sp sync.Pool
	sp.New = func() any { return new(microObj) }
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			obj := sp.Get().(*microObj)
			obj.Reset()
			sp.Put(obj)
		}
	})
}
