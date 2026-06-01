package pool

import (
	"sync"
	"testing"
)

type benchObj struct {
	Data [64]byte
}

func (o benchObj) Reset() {
	o.Data = [64]byte{}
}

func BenchmarkPoolGetPut(b *testing.B) {
	p := NewPool[benchObj]()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			obj := p.Get()
			p.Put(obj)
		}
	})
}

func BenchmarkSyncPoolGetPut(b *testing.B) {
	var sp sync.Pool
	sp.New = func() any {
		return new(benchObj)
	}
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			obj := sp.Get().(*benchObj)
			obj.Reset()
			sp.Put(obj)
		}
	})
}

func BenchmarkRawNew(b *testing.B) {
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			obj := new(benchObj)
			obj.Reset()
			_ = obj
		}
	})
}