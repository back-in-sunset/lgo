# Object Memory Pool Design - ADX High-Performance Toolkit

## Goal

Reduce GC pressure and allocation latency for ADX request/response objects at 1M+ QPS, P99 < 1ms.

## Architecture

Two-tier pool: L1 (Per-shard Ring Buffer, long-lived) + L2 (sync.Pool, GC-managed buffer).

```
Pool[T any]
├── shard 0: ring[256], head, tail  ─┐
├── shard 1: ring[256], head, tail  ─┤  L1: Per-shard Ring Buffer
├── ...                              ├─  (numShards = GOMAXPROCS)
├── shard N: ring[256], head, tail  ─┘
├── victim: sync.Pool                ──  L2: stdlib fallback
└── rand: fastRand (wyrand)          ──  shard selector
```

## Get Flow

1. `fastRand() % numShards` → pick shard
2. Try atomic pop from shard ring buffer (L1)
3. Miss → `sync.Pool.Get()` (L2)
4. Miss → `new(T)` + call `Reset()`

## Put Flow

1. `fastRand() % numShards` → pick shard
2. Try atomic push into shard ring buffer (L1)
3. Full → `sync.Pool.Put()` (L2)

## Shard Ring Buffer

```go
type shard[T any] struct {
    ring  [256]*T       // fixed array of object pointers
    head  uint32        // consumer cursor (atomic)
    tail  uint32        // producer cursor (atomic)
    pad   [8]uint64     // 64-byte padding, prevent false sharing
}
```

### Get (per shard)

```
if head == tail → empty, return nil
head++ (atomic), return ring[head & mask]
```

### Put (per shard)

```
if (tail - head) == capacity → full, return false
ring[tail & mask] = obj, tail++ (atomic)
```

### Key Decisions

- **Relaxed SPSC**: fastRand disperses access; rare collisions protected by `atomic.Uint32` CAS — no data race
- **Monotonic head/tail + bitmask**: `& 255` wrap, no modulo
- **Store `*T` not `T`**: avoid large struct copy; GC scans pointer array (cheaper than linked list)
- **False sharing padding**: head and tail on separate cache lines

## fastRand Shard Selector

wyrand-based fast random for shard selection:

```go
type fastRand struct {
    state uint64
}

func (r *fastRand) next() uint32 {
    r.state += 0xa0761d6478bd642f
    hi, lo := bits.Mul64(r.state, r.state^0xe7037ed1a0b428db)
    return uint32(hi ^ lo)
}
```

Production approach: `atomic.AddUint64(&globalSeed, 1)` mixed with modulo, ~2ns overhead. No per-goroutine state, no allocation.

## Generic Interface

```go
type Resetter interface {
    Reset()
}

type Pool[T Resetter] struct {
    shards    []shard[T]
    numShards uint32
    capacity  uint32
    victim    sync.Pool
}
```

### API

```go
func NewPool[T Resetter](opts ...Option) *Pool[T]
func (p *Pool[T]) Get() *T
func (p *Pool[T]) Put(obj *T)
```

### Options

- `WithCapacity(cap int)` — per-shard capacity, default 256
- `WithShards(n int)` — shard count, default GOMAXPROCS

## GC Interaction

1. **L1 long-lived**: `*T` pointers in ring buffers are strong references — GC never reclaims pooled objects
2. **L2 auto-reclaim**: `sync.Pool` clears on GC, but L1 holds most hot objects — no severe allocation spike
3. **Memory ceiling**: L1 total = `numShards × capacity × sizeof(*T)`, predictable and bounded

## Object Lifecycle

- Most objects: request-scoped — Get at request start, Put at request end
- Minority: async pipeline — may return to different shard, acceptable slight imbalance

## Testing Strategy

1. **Correctness**: single-goroutine Get/Put, same object after Put-then-Get, Reset called on Get
2. **Concurrency**: multi-goroutine Get/Put with `-race`
3. **Stress**: 1M+ Get/Put loops, no deadlock or panic
4. **Benchmarks**: throughput and P99 alloc latency vs `sync.Pool` vs raw `new(T)`
5. **GC impact**: object hit rate before/after `runtime.GC()` for sync.Pool vs this pool

## Package Location

`lgo/pool`
