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