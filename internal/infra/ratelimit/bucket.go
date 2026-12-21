package ratelimit

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const decisionsMetric = "tripgo.ratelimit.decisions"

type Bucket struct {
	mu      sync.Mutex
	rps     float64
	burst   float64
	tokens  float64
	updated time.Time

	decisions metric.Int64Counter
	operation string
	logger    *slog.Logger
}

func New(rps float64, burst int, operation string, meter metric.Meter, logger *slog.Logger) (*Bucket, error) {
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
		rps: rps, burst: float64(burst), tokens: float64(burst), updated: time.Now(),
		decisions: decisions, operation: operation, logger: logger,
	}, nil
}

func (b *Bucket) Wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	delay := b.take()
	if delay == 0 {
		b.record(ctx, "allowed")
		return nil
	}
	b.record(ctx, "throttled")
	b.logger.WarnContext(ctx, "waiting for rate limit token", "operation", b.operation)
	for delay > 0 {
		wait(ctx, delay)
		if err := ctx.Err(); err != nil {
			return err
		}
		delay = b.take()
	}
	return nil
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

	ns := math.Ceil((1 - b.tokens) / b.rps * float64(time.Second))
	if ns >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return max(time.Nanosecond, time.Duration(ns))
}

func (b *Bucket) record(ctx context.Context, result string) {
	b.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", b.operation), attribute.String("result", result)))
}

func wait(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
