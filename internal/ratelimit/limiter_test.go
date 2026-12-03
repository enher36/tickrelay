package ratelimit

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/enher36/tickrelay/internal/model"
)

func TestRegistry(t *testing.T) {
	r := NewRegistry(map[model.Exchange]LimitConfig{
		model.ExchangeOKX:    {RPS: .01, Burst: 1},
		model.ExchangeBitget: {RPS: 2, Burst: 1},
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.Wait(ctx, model.ExchangeOKX); err != nil {
		t.Fatal(err)
	}
	if err := r.Wait(ctx, model.ExchangeOKX); err == nil {
		t.Fatal("a second request would exceed the deadline")
	}
	if err := r.Wait(ctx, model.ExchangeBitget); err != nil {
		t.Fatalf("OKX exhausted the Bitget limiter: %v", err)
	}
	if err := r.Wait(ctx, model.ExchangeBinance); err != nil {
		t.Fatalf("unconfigured exchange: %v", err)
	}
	cancel()
	if err := r.Wait(ctx, model.ExchangeBinance); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled wait = %v", err)
	}
}

func TestBackoff(t *testing.T) {
	base, cap := 100*time.Millisecond, time.Second
	for _, tc := range []struct {
		attempt   int
		low, high time.Duration
	}{
		{0, 50 * time.Millisecond, base},
		{2, 200 * time.Millisecond, 400 * time.Millisecond},
		{100, cap / 2, cap},
	} {
		for range 20 {
			if got := Backoff(tc.attempt, base, cap); got < tc.low || got > tc.high {
				t.Fatalf("attempt %d returned %v outside [%v, %v]", tc.attempt, got, tc.low, tc.high)
			}
		}
	}
	if Backoff(0, 0, cap) != 0 {
		t.Fatal("zero base should disable backoff")
	}
}
