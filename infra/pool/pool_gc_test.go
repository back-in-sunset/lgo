package pool

import (
	"runtime"
	"sync"
	"testing"
)

type gcObj struct {
	Value int
	Data  [128]byte
}

func (o *gcObj) Reset() {
	o.Value = 0
	o.Data = [128]byte{}
}

func TestPoolSurvivesGC(t *testing.T) {
	p := NewPool[gcObj, *gcObj](WithCapacity[gcObj, *gcObj](64), WithShards[gcObj, *gcObj](4))

	objs := make([]*gcObj, 200)
	for i := range objs {
		objs[i] = p.Get()
		objs[i].Value = i + 1
		objs[i].Data[0] = 1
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
			if obj.Value != 0 || obj.Data != [128]byte{} {
				t.Fatalf("Reset not applied after GC: %+v", obj)
			}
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
