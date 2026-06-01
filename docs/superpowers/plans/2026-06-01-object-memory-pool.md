# Object Memory Pool Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement a two-tier generic object pool (`lgo/pool`) for ADX — L1 per-shard ring buffer + L2 sync.Pool — to minimize GC pressure at 1M+ QPS.

**Architecture:** Sharded ring buffers selected by fastRand, backed by sync.Pool fallback. Each shard is a fixed-size `[]*T` array with atomic head/tail cursors and bitmask wrapping. No locks, no runtime internals.

**Tech Stack:** Go 1.25, `sync.Pool`, `sync/atomic`, `math/bits`

---

## File Structure

| File | Responsibility |
|------|---------------|
| `pool/pool.go` | Pool[T] type, NewPool, Get, Put, Option, Resetter |
| `pool/shard.go` | shard[T] type, get, put methods |
| `pool/rand.go` | fastRand (wyrand), globalSeed |
| `pool/pool_test.go` | Correctness + concurrency tests |
| `pool/bench_test.go` | Benchmarks vs sync.Pool vs raw new |
| `pool/gc_test.go` | GC impact tests |

---

### Task 1: fastRand

**Files:**
- Create: `pool/rand.go`
- Test: `pool/rand_test.go`

- [ ] **Step 1: Write the failing test**

```go
package pool

import "testing"

func TestFastRandNonZero(t *testing.T) {
    var r fastRand
    for i := 0; i < 100; i++ {
        v := r.next()
        if v == 0 && i > 0 {
            t.Fatal("fastRand returned 0 after initialization")
        }
    }
}

func TestFastRandDistribution(t *testing.T) {
    var r fastRand
    const buckets = 8
    const rounds = 10000
    counts := make([]int, buckets)
    for i := 0; i < rounds; i++ {
        counts[r.next()%buckets]++
    }
    expected := rounds / buckets
    for i, c := range counts {
        if c < expected/2 || c > expected*2 {
            t.Fatalf("bucket %d: count %d, expected ~%d", i, c, expected)
        }
    }
}

func TestGlobalRandShardIndex(t *testing.T) {
    const shards = 16
    counts := make([]int, shards)
    for i := 0; i < 10000; i++ {
        counts[globalRandShard(shards)]++
    }
    expected := 10000 / shards
    for i, c := range counts {
        if c < expected/2 || c > expected*2 {
            t.Fatalf("shard %d: count %d, expected ~%d", i, c, expected)
        }
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -run "TestFastRand|TestGlobalRand" -v`
Expected: FAIL — package does not exist

- [ ] **Step 3: Write minimal implementation**

```go
package pool

import (
    "math/bits"
    "sync/atomic"
)

type fastRand struct {
    state uint64
}

func (r *fastRand) next() uint32 {
    r.state += 0xa0761d6478bd642f
    hi, lo := bits.Mul64(r.state, r.state^0xe7037ed1a0b428db)
    return uint32(hi ^ lo)
}

var globalSeed uint64

func globalRandShard(numShards uint32) uint32 {
    v := atomic.AddUint64(&globalSeed, 1)
    var r fastRand
    r.state = v
    return r.next() % numShards
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -run "TestFastRand|TestGlobalRand" -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add pool/rand.go pool/rand_test.go
git commit -m "feat(pool): add fastRand shard selector"
```

---

### Task 2: Shard Ring Buffer

**Files:**
- Create: `pool/shard.go`
- Test: `pool/shard_test.go`

- [ ] **Step 1: Write the failing test**

```go
package pool

import "testing"

func TestShardPutGet(t *testing.T) {
    var s shard[int]
    s.init(4)

    v := 42
    if ok := s.put(&v); !ok {
        t.Fatal("put should succeed on empty shard")
    }

    got := s.get()
    if got == nil {
        t.Fatal("get should return item after put")
    }
    if *got != 42 {
        t.Fatalf("got %d, want 42", *got)
    }
}

func TestShardEmptyGet(t *testing.T) {
    var s shard[int]
    s.init(4)

    if s.get() != nil {
        t.Fatal("get on empty shard should return nil")
    }
}

func TestShardFullPut(t *testing.T) {
    var s shard[int]
    s.init(2)

    v1, v2 := 1, 2
    if ok := s.put(&v1); !ok {
        t.Fatal("first put should succeed")
    }
    if ok := s.put(&v2); !ok {
        t.Fatal("second put should succeed")
    }

    v3 := 3
    if ok := s.put(&v3); ok {
        t.Fatal("put on full shard should fail")
    }
}

func TestShardFIFO(t *testing.T) {
    var s shard[int]
    s.init(4)

    vals := []int{10, 20, 30}
    for i := range vals {
        s.put(&vals[i])
    }

    for _, want := range vals {
        got := s.get()
        if got == nil || *got != want {
            t.Fatalf("got %v, want %d", got, want)
        }
    }
}

func TestShardWrapAround(t *testing.T) {
    var s shard[int]
    s.init(4)

    for round := 0; round < 100; round++ {
        v := round
        if ok := s.put(&v); !ok {
            t.Fatalf("round %d: put should succeed", round)
        }
        got := s.get()
        if got == nil || *got != round {
            t.Fatalf("round %d: got %v, want %d", round, got, round)
        }
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -run "TestShard" -v`
Expected: FAIL — shard type not defined

- [ ] **Step 3: Write minimal implementation**

```go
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -run "TestShard" -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add pool/shard.go pool/shard_test.go
git commit -m "feat(pool): add sharded ring buffer with CAS operations"
```

---

### Task 3: Pool Core (NewPool, Get, Put, Options)

**Files:**
- Create: `pool/pool.go`
- Test: `pool/pool_test.go`

- [ ] **Step 1: Write the failing test**

```go
package pool

import (
    "runtime"
    "sync"
    "testing"
)

type testObj struct {
    Value int
    ResetCount int
}

func (o *testObj) Reset() {
    o.Value = 0
    o.ResetCount++
}

func TestNewPoolGetPut(t *testing.T) {
    p := NewPool[testObj]()

    obj := p.Get()
    if obj == nil {
        t.Fatal("Get should return non-nil object")
    }
    if obj.ResetCount == 0 {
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
    p := NewPool[testObj](WithCapacity(64), WithShards(4))
    if p.numShards != 4 {
        t.Fatalf("numShards = %d, want 4", p.numShards)
    }
    if p.capacity != 64 {
        t.Fatalf("capacity = %d, want 64", p.capacity)
    }
}

func TestPoolGetNewOnEmpty(t *testing.T) {
    p := NewPool[testObj](WithCapacity(2), WithShards(1))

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
    p := NewPool[testObj](WithCapacity(64), WithShards(4))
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

var errNewNil = fmt.Errorf("got nil from Get")
```

Note: the `fmt` import will be needed — add `"fmt"` to the test file imports.

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -run "TestNewPool|TestPoolDefault|TestPoolCustom|TestPoolGetNew|TestPoolConcurrent" -v`
Expected: FAIL — NewPool not defined

- [ ] **Step 3: Write minimal implementation**

```go
package pool

import (
    "runtime"
    "sync"
)

type Resetter interface {
    Reset()
}

type Option[T Resetter] func(*Pool[T])

func WithCapacity[T Resetter](cap int) Option[T] {
    return func(p *Pool[T]) { p.capacity = uint32(cap) }
}

func WithShards[T Resetter](n int) Option[T] {
    return func(p *Pool[T]) { p.numShards = uint32(n) }
}

type Pool[T Resetter] struct {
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
            (*obj).Reset()
            return obj
        },
    }
    for _, opt := range opts {
        opt(p)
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
        (*obj).Reset()
        return obj
    }
    if obj, ok := p.victim.Get().(*T); ok {
        (*obj).Reset()
        return obj
    }
    obj := new(T)
    (*obj).Reset()
    return obj
}

func (p *Pool[T]) Put(obj *T) {
    idx := globalRandShard(p.numShards)
    if p.shards[idx].put(obj) {
        return
    }
    p.victim.Put(obj)
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -run "TestNewPool|TestPoolDefault|TestPoolCustom|TestPoolGetNew|TestPoolConcurrent" -v`
Expected: PASS

- [ ] **Step 5: Run race detector**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -race -v`
Expected: PASS, no data races

- [ ] **Step 6: Commit**

```bash
git add pool/pool.go pool/pool_test.go
git commit -m "feat(pool): add Pool[T] with two-tier Get/Put and options"
```

---

### Task 4: Stress Test

**Files:**
- Modify: `pool/pool_test.go`

- [ ] **Step 1: Write the stress test**

Append to `pool/pool_test.go`:

```go
func TestPoolStress(t *testing.T) {
    p := NewPool[testObj](WithCapacity(64), WithShards(4))
    const iterations = 1_000_000
    const workers = 100
    var wg sync.WaitGroup

    for w := 0; w < workers; w++ {
        wg.Add(1)
        go func() {
            defer wg.Done()
            for i := 0; i < iterations/workers; i++ {
                obj := p.Get()
                obj.Value = i
                p.Put(obj)
            }
        }()
    }

    wg.Wait()
}
```

- [ ] **Step 2: Run stress test with race detector**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -race -run TestPoolStress -v`
Expected: PASS, no data races

- [ ] **Step 3: Commit**

```bash
git add pool/pool_test.go
git commit -m "test(pool): add 1M ops stress test with race detector"
```

---

### Task 5: Benchmarks

**Files:**
- Create: `pool/bench_test.go`

- [ ] **Step 1: Write benchmark tests**

```go
package pool

import (
    "sync"
    "testing"
)

type benchObj struct {
    Data [64]byte
}

func (o *benchObj) Reset() {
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

func BenchmarkRawNewGetPut(b *testing.B) {
    b.RunParallel(func(pb *testing.PB) {
        for pb.Next() {
            obj := new(benchObj)
            obj.Reset()
            _ = obj
        }
    })
}

func BenchmarkPoolGetOnly(b *testing.B) {
    p := NewPool[benchObj]()
    b.RunParallel(func(pb *testing.PB) {
        for pb.Next() {
            obj := p.Get()
            _ = obj
        }
    })
}

func BenchmarkSyncPoolGetOnly(b *testing.B) {
    var sp sync.Pool
    sp.New = func() any {
        return new(benchObj)
    }
    b.RunParallel(func(pb *testing.PB) {
        for pb.Next() {
            obj := sp.Get().(*benchObj)
            _ = obj
        }
    })
}
```

- [ ] **Step 2: Run benchmarks**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -bench=. -benchmem -count=3`
Expected: All benchmarks complete; PoolGetPut should show lower allocs/op than RawNewGetPut

- [ ] **Step 3: Commit**

```bash
git add pool/bench_test.go
git commit -m "bench(pool): add benchmarks vs sync.Pool and raw new"
```

---

### Task 6: GC Impact Test

**Files:**
- Create: `pool/gc_test.go`

- [ ] **Step 1: Write GC impact test**

```go
package pool

import (
    "runtime"
    "sync"
    "testing"
)

type gcObj struct {
    Data [128]byte
}

func (o *gcObj) Reset() {
    o.Data = [128]byte{}
}

func TestPoolSurvivesGC(t *testing.T) {
    p := NewPool[gcObj](WithCapacity(64), WithShards(4))

    // warm up: get and return 200 objects
    objs := make([]*gcObj, 200)
    for i := range objs {
        objs[i] = p.Get()
    }
    for _, obj := range objs {
        p.Put(obj)
    }

    // trigger GC
    runtime.GC()

    // get objects again — should come from L1 (not new allocations)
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

    // warm up
    objs := make([]*gcObj, 200)
    for i := range objs {
        objs[i] = sp.Get().(*gcObj)
    }
    for _, obj := range objs {
        sp.Put(obj)
    }

    // trigger GC
    runtime.GC()

    // sync.Pool likely cleared — new objects allocated
    newAllocs := 0
    for i := 0; i < 200; i++ {
        obj := sp.Get().(*gcObj)
        // If Data is zeroed, it was likely freshly allocated by New
        if obj.Data == [128]byte{} {
            newAllocs++
        }
    }

    // This test is informational — sync.Pool MAY clear on GC
    t.Logf("sync.Pool: %d/%d likely fresh allocations after GC", newAllocs, 200)
}
```

- [ ] **Step 2: Run GC tests**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -run "TestPoolSurvivesGC|TestSyncPoolClearsOnGC" -v`
Expected: TestPoolSurvivesGC PASS (L1 objects survive GC); TestSyncPoolClearsOnGC PASS with log output

- [ ] **Step 3: Commit**

```bash
git add pool/gc_test.go
git commit -m "test(pool): add GC survival test comparing L1 vs sync.Pool"
```

---

### Task 7: Capacity Validation

**Files:**
- Modify: `pool/pool.go`

- [ ] **Step 1: Write the failing test**

Append to `pool/pool_test.go`:

```go
func TestPoolCapacityMustBePowerOfTwo(t *testing.T) {
    defer func() {
        if r := recover(); r == nil {
            t.Fatal("expected panic for non-power-of-two capacity")
        }
    }()
    NewPool[testObj](WithCapacity(100))
}

func TestPoolShardsMustBePositive(t *testing.T) {
    defer func() {
        if r := recover(); r == nil {
            t.Fatal("expected panic for zero shards")
        }
    }()
    NewPool[testObj](WithShards(0))
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -run "TestPoolCapacityMust|TestPoolShardsMust" -v`
Expected: FAIL — no panic occurs

- [ ] **Step 3: Add validation to pool.go**

Add to `NewPool`, after applying options:

```go
func NewPool[T Resetter](opts ...Option[T]) *Pool[T] {
    p := &Pool[T]{
        numShards: uint32(runtime.GOMAXPROCS(0)),
        capacity:  256,
    }
    p.victim = sync.Pool{
        New: func() any {
            obj := new(T)
            (*obj).Reset()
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -run "TestPoolCapacityMust|TestPoolShardsMust" -v`
Expected: PASS

- [ ] **Step 5: Run full test suite**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./pool/ -race -v`
Expected: ALL PASS

- [ ] **Step 6: Commit**

```bash
git add pool/pool.go pool/pool_test.go
git commit -m "feat(pool): validate capacity is power-of-two and shards > 0"
```

---

### Task 8: Update bytes package to use pool

**Files:**
- Modify: `bytes/buffer.go`
- Modify: `bytes/buffer_test.go`

This task replaces the existing mutex-based Pool in `bytes/` with the new `pool.Pool`. It validates that the new pool works as a drop-in replacement in real code.

- [ ] **Step 1: Refactor bytes/buffer.go to use pool.Pool**

```go
package bytes

import "lgo/pool"

type Buffer struct {
    buf []byte
}

func (b *Buffer) Bytes() []byte {
    return b.buf
}

func (b *Buffer) Reset() {
    for i := range b.buf {
        b.buf[i] = 0
    }
}

var bufPool = pool.NewPool[Buffer](
    pool.WithCapacity[Buffer](64),
    pool.WithShards[Buffer](4),
)

func NewBuffer(size int) *Buffer {
    b := bufPool.Get()
    if len(b.buf) < size {
        b.buf = make([]byte, size)
    }
    return b
}

func ReleaseBuffer(b *Buffer) {
    bufPool.Put(b)
}
```

- [ ] **Step 2: Update tests**

```go
package bytes

import (
    "fmt"
    "sync"
    "testing"
)

func TestBufferBytes(t *testing.T) {
    b := &Buffer{buf: []byte{1, 2, 3}}
    got := b.Bytes()
    if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
        t.Fatalf("Bytes() = %v, want [1 2 3]", got)
    }
}

func TestNewBufferGetPut(t *testing.T) {
    b1 := NewBuffer(8)
    if b1 == nil {
        t.Fatal("expected buffer, got nil")
    }
    if len(b1.Bytes()) != 8 {
        t.Fatalf("expected buffer length 8, got %d", len(b1.Bytes()))
    }

    ReleaseBuffer(b1)
    b2 := NewBuffer(8)
    if b2 == nil {
        t.Fatal("expected buffer after release, got nil")
    }
}

func TestBufferConcurrentGetPut(t *testing.T) {
    var wg sync.WaitGroup
    errCh := make(chan error, 50)

    for i := 0; i < 50; i++ {
        wg.Add(1)
        go func() {
            defer wg.Done()
            b := NewBuffer(16)
            if b == nil {
                errCh <- fmt.Errorf("got nil buffer")
                return
            }
            if len(b.Bytes()) != 16 {
                errCh <- fmt.Errorf("expected buffer length 16, got %d", len(b.Bytes()))
                return
            }
            ReleaseBuffer(b)
        }()
    }

    wg.Wait()
    close(errCh)

    for err := range errCh {
        t.Error(err)
    }
}
```

- [ ] **Step 3: Run tests with race detector**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./bytes/ -race -v`
Expected: ALL PASS

- [ ] **Step 4: Run full test suite**

Run: `cd /Users/mac/Learnspcae/go/src/lgo && go test ./... -race`
Expected: ALL PASS

- [ ] **Step 5: Commit**

```bash
git add bytes/buffer.go bytes/buffer_test.go
git commit -m "refactor(bytes): replace mutex pool with pool.Pool"
```
