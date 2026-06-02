package ratelimit

// Limiter rate limiter.
type Limiter interface {
	Allow(key string) bool
}
