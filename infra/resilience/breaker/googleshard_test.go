package breaker

import (
	"context"
	"testing"
	"time"
)

func TestSREBreakerExecuteReturnsBizResultWhenFast(t *testing.T) {
	b := NewSREBreaker[int](1, 1.0, 1)

	got, err := b.Execute(
		context.Background(),
		50*time.Millisecond,
		func() (int, error) {
			return 42, nil
		},
		func() (int, error) {
			t.Fatal("fallback should not be called")
			return 0, nil
		},
	)
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	if got != 42 {
		t.Fatalf("Execute = %d, want 42", got)
	}
}

func TestSREBreakerExecuteFallsBackOnTimeout(t *testing.T) {
	b := NewSREBreaker[int](1, 1.0, 1)

	got, err := b.Execute(
		context.Background(),
		1*time.Millisecond,
		func() (int, error) {
			time.Sleep(10 * time.Millisecond)
			return 42, nil
		},
		func() (int, error) {
			return 7, nil
		},
	)
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}
	if got != 7 {
		t.Fatalf("Execute = %d, want fallback 7", got)
	}
}
