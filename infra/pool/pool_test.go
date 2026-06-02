package pool

import (
	"sync"
	"testing"
)

type testObj struct {
	Value int
	Buf   []byte
}

func (o *testObj) Reset() {
	o.Value = 0
	o.Buf = o.Buf[:0]
}

func TestNewPoolDefaults(t *testing.T) {
	p := NewPool[testObj, *testObj]()
	if p == nil {
		t.Fatal("expected pool, got nil")
	}
	if p.numShards == 0 || (p.numShards&(p.numShards-1)) != 0 {
		t.Fatalf("numShards must be power of two, got %d", p.numShards)
	}
	if p.capacity != 256 {
		t.Fatalf("default capacity = %d, want 256", p.capacity)
	}
}

func TestPoolGetPutRoundTrip(t *testing.T) {
	p := NewPool[testObj, *testObj](WithCapacity[testObj, *testObj](4), WithShards[testObj, *testObj](2))

	obj := p.Get()
	if obj == nil {
		t.Fatal("expected object")
	}
	obj.Value = 123
	obj.Buf = append(obj.Buf, 1, 2, 3)
	p.Put(obj)

	got := p.Get()
	if got == nil {
		t.Fatal("expected object after put")
	}
	if got.Value != 0 {
		t.Fatalf("Reset() not applied, value=%d", got.Value)
	}
	if len(got.Buf) != 0 {
		t.Fatalf("Reset() not applied, len=%d", len(got.Buf))
	}
}

func TestPoolFallbackToVictim(t *testing.T) {
	p := NewPool[testObj, *testObj](WithCapacity[testObj, *testObj](1), WithShards[testObj, *testObj](1))

	a := p.Get()
	b := p.Get()
	if a == nil || b == nil {
		t.Fatal("expected non-nil objects")
	}
	p.Put(a)
	p.Put(b)

	c := p.Get()
	d := p.Get()
	if c == nil || d == nil {
		t.Fatal("expected objects from pool after fallback")
	}
}

func TestPoolOptionValidation(t *testing.T) {
	tests := []struct {
		name string
		fn   func()
	}{
		{
			name: "bad shards",
			fn: func() {
				NewPool[testObj, *testObj](WithShards[testObj, *testObj](3))
			},
		},
		{
			name: "bad capacity",
			fn: func() {
				NewPool[testObj, *testObj](WithCapacity[testObj, *testObj](3))
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected panic")
				}
			}()
			tc.fn()
		})
	}
}

func TestPoolConcurrentRoundTrip(t *testing.T) {
	p := NewPool[testObj, *testObj](WithCapacity[testObj, *testObj](64), WithShards[testObj, *testObj](4))

	const workers = 16
	const rounds = 2000

	var wg sync.WaitGroup
	errCh := make(chan string, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < rounds; j++ {
				obj := p.Get()
				if obj == nil {
					errCh <- "got nil object"
					return
				}
				obj.Value = id*rounds + j
				obj.Buf = append(obj.Buf, byte(j))
				p.Put(obj)
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
