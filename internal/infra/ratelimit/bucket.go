package ratelimit

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const decisionsMetric = "tripgo.ratelimit.decisions"

// Bucket starts full and replenishes tokens on demand. Share one bucket
// across all workers that send requests to the same service.
type Bucket struct {
	mu      sync.Mutex
	rps     float64
	burst   float64
	tokens  float64
	updated time.Time

	decisions metric.Int64Counter
}

func New(rps float64, burst int, meter metric.Meter) (*Bucket, error) {
	if !(rps > 0 && rps <= math.MaxFloat64) {
		return nil, fmt.Errorf("rate limit RPS must be positive and finite")
	}
	if burst <= 0 {
		return nil, fmt.Errorf("rate limit burst must be positive")
	}
	decisions, err := meter.Int64Counter(decisionsMetric, metric.WithUnit("{decision}"))
	if err != nil {
		return nil, fmt.Errorf("create rate limit decisions counter: %w", err)
	}
	return &Bucket{
		rps: rps, burst: float64(burst), tokens: float64(burst), updated: time.Now(), decisions: decisions,
	}, nil
}

// Wait acquires one token or returns when ctx ends. Waiters do not reserve
// tokens, so cancellation does not reduce capacity for other callers.
func (b *Bucket) Wait(ctx context.Context) error {
	for ctx.Err() == nil {
		delay := b.take()
		if delay == 0 {
			b.record(ctx, "allowed")
			return nil
		}
		wait(ctx, delay)
	}
	err := ctx.Err()
	result := "canceled"
	if err == context.DeadlineExceeded {
		result = "deadline"
	}
	b.record(ctx, result)
	return err
}

func (b *Bucket) take() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	b.tokens = min(b.burst, b.tokens+now.Sub(b.updated).Seconds()*b.rps)
	b.updated = now
	if b.tokens >= 1 {
		b.tokens--
		return 0
	}

	// Round up to avoid spinning if the time until a token is below one nanosecond.
	ns := math.Ceil((1 - b.tokens) / b.rps * float64(time.Second))
	if ns >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return max(time.Nanosecond, time.Duration(ns))
}

func (b *Bucket) record(ctx context.Context, result string) {
	b.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func wait(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
