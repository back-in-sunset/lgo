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