package pool

import (
    "fmt"
    "runtime"
    "sync"
    "testing"
)

type testObj struct {
    Value int
}

func (o testObj) Reset() {
    o.Value = 0
}

var errNewNil = fmt.Errorf("got nil from Get")

func TestNewPoolGetPut(t *testing.T) {
    p := NewPool[testObj]()

    obj := p.Get()
    if obj == nil {
        t.Fatal("Get should return non-nil object")
    }
    if obj.Value != 0 {
        t.Fatal("Reset should be called on new object")
    }

    obj.Value = 99
    p.Put(obj)

    obj2 := p.Get()
    if obj2 != obj {
        t.Fatal("Get after Put should return same object")
    }
}

func TestPoolDefaultOptions(t *testing.T) {
    p := NewPool[testObj]()
    if p.numShards != uint32(runtime.GOMAXPROCS(0)) {
        t.Fatalf("numShards = %d, want %d", p.numShards, runtime.GOMAXPROCS(0))
    }
    if p.capacity != 256 {
        t.Fatalf("capacity = %d, want 256", p.capacity)
    }
}

func TestPoolCustomOptions(t *testing.T) {
    p := NewPool[testObj](WithCapacity[testObj](64), WithShards[testObj](4))
    if p.numShards != 4 {
        t.Fatalf("numShards = %d, want 4", p.numShards)
    }
    if p.capacity != 64 {
        t.Fatalf("capacity = %d, want 64", p.capacity)
    }
}

func TestPoolGetNewOnEmpty(t *testing.T) {
    p := NewPool[testObj](WithCapacity[testObj](2), WithShards[testObj](1))

    objs := make([]*testObj, 10)
    for i := range objs {
        objs[i] = p.Get()
        if objs[i] == nil {
            t.Fatalf("Get %d should return non-nil", i)
        }
    }

    for _, obj := range objs {
        p.Put(obj)
    }
}

func TestPoolConcurrentGetPut(t *testing.T) {
    p := NewPool[testObj](WithCapacity[testObj](64), WithShards[testObj](4))
    var wg sync.WaitGroup
    errCh := make(chan error, 200)

    for i := 0; i < 200; i++ {
        wg.Add(1)
        go func() {
            defer wg.Done()
            obj := p.Get()
            if obj == nil {
                errCh <- errNewNil
                return
            }
            obj.Value = 42
            p.Put(obj)
        }()
    }

    wg.Wait()
    close(errCh)
    for err := range errCh {
        t.Error(err)
    }
}

func TestPoolCapacityMustBePowerOfTwo(t *testing.T) {
    defer func() {
        if r := recover(); r == nil {
            t.Fatal("expected panic for non-power-of-two capacity")
        }
    }()
    NewPool[testObj](WithCapacity[testObj](100))
}

func TestPoolShardsMustBePositive(t *testing.T) {
    defer func() {
        if r := recover(); r == nil {
            t.Fatal("expected panic for zero shards")
        }
    }()
    NewPool[testObj](WithShards[testObj](0))
}

func TestPoolStress(t *testing.T) {
    p := NewPool[testObj](WithCapacity[testObj](64), WithShards[testObj](4))
    const iterations = 1_000_000
    const workers = 100
    var wg sync.WaitGroup

    for w := range workers {
        wg.Add(1)
        go func() {
            defer wg.Done()
            for i := 0; i < iterations/workers; i++ {
                obj := p.Get()
                obj.Value = i
                p.Put(obj)
            }
        }()
        _ = w
    }

    wg.Wait()
}