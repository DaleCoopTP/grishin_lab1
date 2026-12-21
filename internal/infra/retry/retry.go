package retry

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

type Config struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

// Decision classifies a failed attempt. RetryAfter overrides the backoff when
// the peer supplies a delay, including zero.
type Decision struct {
	Retry      bool
	RetryAfter *time.Duration
}

type Policy struct {
	cfg Config
}

func New(cfg Config) (Policy, error) {
	switch {
	case cfg.MaxAttempts < 1:
		return Policy{}, fmt.Errorf("max attempts must be positive")
	case cfg.Initial <= 0 || cfg.Max < cfg.Initial:
		return Policy{}, fmt.Errorf("backoff must satisfy 0 < initial <= max")
	case !(cfg.Multiplier > 1 && cfg.Multiplier <= math.MaxFloat64):
		return Policy{}, fmt.Errorf("backoff multiplier must be finite and greater than 1")
	case !(cfg.Jitter > 0 && cfg.Jitter <= 1):
		return Policy{}, fmt.Errorf("backoff jitter must be in (0, 1]")
	default:
		return Policy{cfg: cfg}, nil
	}
}

// Delay returns the delay for a zero-based retry index. It can also be used to
// schedule the next attempt in persistent storage.
func (p Policy) Delay(retryIndex int) time.Duration {
	return p.delay(retryIndex, rand.Float64()) //nolint:gosec // Backoff jitter does not require cryptographic randomness.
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

// Do runs op up to MaxAttempts times, including the first call. The caller
// supplies the context for the entire operation and classifies transport errors.
func (p Policy) Do(ctx context.Context, op func(context.Context) error, classify func(error) Decision) error {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := op(ctx)
		if err == nil {
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if attempt >= p.cfg.MaxAttempts {
			return err
		}
		decision := classify(err)
		if !decision.Retry {
			return err
		}
		delay := time.Duration(0)
		if decision.RetryAfter != nil {
			delay = *decision.RetryAfter
		} else {
			delay = p.Delay(attempt - 1)
		}
		if err := wait(ctx, delay); err != nil {
			return err
		}
	}
}

func wait(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
