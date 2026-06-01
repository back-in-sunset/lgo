package bytes

import (
	"fmt"
	"sync"
	"testing"
)

func TestBufferBytes(t *testing.T) {
	b := Buffer{buf: []byte{1, 2, 3}}
	got := b.Bytes()
	if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
		t.Fatalf("Bytes() = %v, want [1 2 3]", got)
	}
}

func TestNewPoolGetPut(t *testing.T) {
	p := NewPool(2, 8)

	b1 := p.Get()
	if b1 == nil {
		t.Fatal("expected first buffer, got nil")
	}
	if len(b1.Bytes()) != 8 {
		t.Fatalf("expected buffer length 8, got %d", len(b1.Bytes()))
	}

	b2 := p.Get()
	if b2 == nil {
		t.Fatal("expected second buffer, got nil")
	}
	if b1 == b2 {
		t.Fatal("expected second buffer to be a different instance")
	}

	p.Put(b1)
	b3 := p.Get()
	if b3 != b1 {
		t.Fatal("expected buffer returned after Put to be the same instance")
	}
}

func TestNewPoolGrow(t *testing.T) {
	p := NewPool(1, 4)

	b1 := p.Get()
	if b1 == nil {
		t.Fatal("expected first buffer, got nil")
	}

	b2 := p.Get()
	if b2 == nil {
		t.Fatal("expected second buffer after grow, got nil")
	}
	if b1 == b2 {
		t.Fatal("expected new buffer instance after pool grow")
	}
	if len(b2.Bytes()) != 4 {
		t.Fatalf("expected grown buffer length 4, got %d", len(b2.Bytes()))
	}
}

func TestPoolConcurrentGetPut(t *testing.T) {
	p := NewPool(4, 16)
	var wg sync.WaitGroup
	errCh := make(chan error, 50)

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b := p.Get()
			if b == nil {
				errCh <- fmt.Errorf("got nil buffer")
				return
			}
			if len(b.Bytes()) != 16 {
				errCh <- fmt.Errorf("expected buffer length 16, got %d", len(b.Bytes()))
				return
			}
			p.Put(b)
		}()
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Error(err)
	}
}
