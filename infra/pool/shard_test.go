package pool

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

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

func TestShardConcurrentGetPut(t *testing.T) {
	var s shard[int]
	s.init(8)

	const workers = 8
	const rounds = 2000
	const total = workers * rounds

	var wg sync.WaitGroup
	done := make(chan struct{})
	var consumed atomic.Int64
	var produced atomic.Int64

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < rounds; j++ {
				v := id*rounds + j
				for !s.put(&v) {
					time.Sleep(time.Microsecond)
				}
				produced.Add(1)
			}
		}(i)
	}

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for consumed.Load() < total {
				if got := s.get(); got != nil {
					consumed.Add(1)
					_ = *got
				} else {
					time.Sleep(time.Microsecond)
				}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent shard test timed out")
	}

	if got := consumed.Load(); got != total {
		t.Fatalf("consumed %d items, want %d", got, total)
	}
	if got := produced.Load(); got != total {
		t.Fatalf("produced %d items, want %d", got, total)
	}
}
