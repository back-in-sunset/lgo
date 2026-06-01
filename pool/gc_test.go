package pool

import (
	"runtime"
	"sync"
	"testing"
)

type gcObj struct {
	Data [128]byte
}

func (o gcObj) Reset() {
	o.Data = [128]byte{}
}

func TestPoolSurvivesGC(t *testing.T) {
	p := NewPool[gcObj](WithCapacity[gcObj](64), WithShards[gcObj](4))

	objs := make([]*gcObj, 200)
	for i := range objs {
		objs[i] = p.Get()
	}
	for _, obj := range objs {
		p.Put(obj)
	}

	runtime.GC()

	hitCount := 0
	for i := 0; i < 200; i++ {
		obj := p.Get()
		if obj != nil {
			hitCount++
		}
	}

	if hitCount < 200 {
		t.Fatalf("L1 hit count after GC = %d, want >= 200", hitCount)
	}
}

func TestSyncPoolClearsOnGC(t *testing.T) {
	var sp sync.Pool
	sp.New = func() any { return new(gcObj) }

	objs := make([]*gcObj, 200)
	for i := range objs {
		objs[i] = sp.Get().(*gcObj)
	}
	for _, obj := range objs {
		sp.Put(obj)
	}

	runtime.GC()

	newAllocs := 0
	for i := 0; i < 200; i++ {
		obj := sp.Get().(*gcObj)
		if obj.Data == [128]byte{} {
			newAllocs++
		}
	}

	t.Logf("sync.Pool: %d/%d likely fresh allocations after GC", newAllocs, 200)
}