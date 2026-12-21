package retry

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Config struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

type Decision struct {
	Retry      bool
	RetryAfter *time.Duration
	Stop       <-chan struct{}
}

type Policy struct {
	cfg      Config
	attempts metric.Int64Counter
	logger   *slog.Logger
}

func New(cfg Config, meter metric.Meter, logger *slog.Logger) (Policy, error) {
	switch {
	case cfg.MaxAttempts < 1:
		return Policy{}, fmt.Errorf("max attempts must be positive")
	case cfg.Initial <= 0 || cfg.Max < cfg.Initial:
		return Policy{}, fmt.Errorf("backoff must satisfy 0 < initial <= max")
	case !(cfg.Multiplier > 1 && cfg.Multiplier <= math.MaxFloat64):
		return Policy{}, fmt.Errorf("backoff multiplier must be finite and greater than 1")
	case !(cfg.Jitter > 0 && cfg.Jitter <= 1):
		return Policy{}, fmt.Errorf("backoff jitter must be in (0, 1]")
	}
	attempts, err := meter.Int64Counter("tripgo.retry.attempts", metric.WithUnit("{attempt}"))
	if err != nil {
		return Policy{}, fmt.Errorf("create retry attempts counter: %w", err)
	}
	return Policy{cfg: cfg, attempts: attempts, logger: logger}, nil
}

func (p Policy) Delay(retryIndex int) time.Duration {
	return p.delay(retryIndex, rand.Float64()) //nolint:gosec
}

func (p Policy) delay(retryIndex int, sample float64) time.Duration {
	ceiling := float64(p.cfg.Max)
	base := min(ceiling, float64(p.cfg.Initial)*math.Pow(p.cfg.Multiplier, float64(max(0, retryIndex))))
	jittered := base * (1 + p.cfg.Jitter*(2*sample-1))
	if jittered >= ceiling {
		return p.cfg.Max
	}
	return time.Duration(jittered)
}

func (p Policy) record(ctx context.Context, operation, outcome string) {
	p.attempts.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation), attribute.String("outcome", outcome)))
}

func (p Policy) Attempt(ctx context.Context, operation string, attempt int, op func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if attempt > 1 {
		p.record(ctx, operation, "retry")
		p.logger.WarnContext(ctx, "retrying outgoing call", "operation", operation, "attempt", attempt)
	}
	err := op(ctx)
	if err == nil {
		p.record(ctx, operation, "success")
	}
	return err
}

func (p Policy) Do(ctx context.Context, operation string, op func(context.Context) error, classify func(error) Decision) error {
	for attempt := 1; ; attempt++ {
		err := p.Attempt(ctx, operation, attempt, op)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return p.interrupted(ctx, operation)
		}
		decision := classify(err)
		if !decision.Retry {
			return err
		}
		if attempt >= p.cfg.MaxAttempts {
			p.record(ctx, operation, "exhausted")
			return err
		}
		delay := time.Duration(0)
		if decision.RetryAfter != nil {
			delay = *decision.RetryAfter
		} else {
			delay = p.Delay(attempt - 1)
		}
		if !wait(ctx, delay, decision.Stop) {
			if ctx.Err() != nil {
				return p.interrupted(ctx, operation)
			}
			return err
		}
	}
}

func (p Policy) interrupted(ctx context.Context, operation string) error {
	if ctx.Err() == context.DeadlineExceeded {
		p.record(ctx, operation, "exhausted")
	}
	return ctx.Err()
}

func wait(ctx context.Context, delay time.Duration, stop <-chan struct{}) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}
