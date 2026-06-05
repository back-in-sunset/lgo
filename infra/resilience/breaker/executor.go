package breaker

import (
	"context"
	"time"
)

type execHooks interface {
	shouldDrop() bool
	onRequest()
	onAccept()
}

func executeWithFallback[T any](
	ctx context.Context,
	timeout time.Duration,
	hooks execHooks,
	biz BizTask[T],
	fallback FallbackTask[T],
) (T, error) {
	if hooks.shouldDrop() {
		return fallback()
	}

	hooks.onRequest()

	type result struct {
		val T
		err error
	}
	ch := make(chan result, 1)

	go func() {
		v, e := biz()
		ch <- result{val: v, err: e}
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return fallback()
	case <-timer.C:
		return fallback()
	case res := <-ch:
		if res.err != nil {
			return fallback()
		}
		hooks.onAccept()
		return res.val, nil
	}
}
