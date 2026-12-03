// Package ratelimit provides per-exchange request limits and retry delays.
package ratelimit

import (
	"context"
	"math"
	"math/rand/v2"
	"time"

	"github.com/enher36/tickrelay/internal/model"
	"golang.org/x/time/rate"
)

type LimitConfig struct {
	RPS   float64
	Burst int
}

// Registry is immutable after construction. Exchanges omitted from the map are unlimited.
type Registry struct {
	limits map[model.Exchange]*rate.Limiter
}

func NewRegistry(limits map[model.Exchange]LimitConfig) *Registry {
	r := &Registry{limits: make(map[model.Exchange]*rate.Limiter, len(limits))}
	for ex, cfg := range limits {
		rps, burst := cfg.RPS, cfg.Burst
		if rps <= 0 || math.IsNaN(rps) || math.IsInf(rps, 0) || burst <= 0 {
			rps, burst = 0, 0
		}
		r.limits[ex] = rate.NewLimiter(rate.Limit(rps), burst)
	}
	return r
}

func (r *Registry) Wait(ctx context.Context, ex model.Exchange) error {
	if r != nil {
		if limiter := r.limits[ex]; limiter != nil {
			return limiter.Wait(ctx)
		}
	}
	return ctx.Err()
}

// Backoff returns half to all of min(cap, base*2^attempt), with attempt zero first.
func Backoff(attempt int, base, cap time.Duration) time.Duration {
	if base <= 0 || cap <= 0 {
		return 0
	}
	delay := min(base, cap)
	for i := 0; i < attempt && delay < cap; i++ {
		if delay > cap/2 {
			delay = cap
			break
		}
		delay *= 2
	}
	return delay - time.Duration(rand.Int64N(int64(delay/2)+1))
}
