package circuitbreaker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var (
	ErrOpen       = errors.New("push circuit breaker is open")
	ErrProbeLimit = errors.New("push circuit breaker has no probe slots")
)

type Outcome int

const (
	Ignored Outcome = iota
	Success
	Failure
)

type state string

const (
	closed   state = "closed"
	open     state = "open"
	halfOpen state = "half-open"
)

type Config struct {
	FailureThreshold int
	OpenTimeout      time.Duration
	SuccessThreshold int
}

type Breaker struct {
	mu   sync.Mutex
	cfg  Config
	base context.Context

	state     state
	openedAt  time.Time
	failures  int
	successes int
	probes    int

	// Each admission period has a distinct context. Opening the circuit
	// cancels calls in that period and invalidates their eventual results.
	gate     context.Context
	stopGate context.CancelFunc

	transitions metric.Int64Counter
}

func New(ctx context.Context, cfg Config, meter metric.Meter) (*Breaker, error) {
	if cfg.FailureThreshold <= 0 || cfg.OpenTimeout <= 0 || cfg.SuccessThreshold <= 0 {
		return nil, fmt.Errorf("circuit breaker thresholds and open time must be positive")
	}
	transitions, err := meter.Int64Counter("tripgo.push.circuit_breaker.transitions", metric.WithUnit("{transition}"))
	if err != nil {
		return nil, fmt.Errorf("create circuit breaker transition counter: %w", err)
	}
	base := context.WithoutCancel(ctx)
	gate, stopGate := context.WithCancel(base)
	b := &Breaker{cfg: cfg, base: base, gate: gate, stopGate: stopGate, state: closed, transitions: transitions}
	if _, err := meter.Int64ObservableGauge("tripgo.push.circuit_breaker.state",
		metric.WithUnit("1"), metric.WithInt64Callback(b.observeState)); err != nil {
		return nil, fmt.Errorf("create circuit breaker state gauge: %w", err)
	}
	return b, nil
}

// Do admits an attempt before it can wait on downstream resources.
// Ignored attempts do not count as successes or failures.
func (b *Breaker) Do(ctx context.Context, call func(context.Context) (Outcome, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	gate, err := b.acquire(ctx)
	if err != nil {
		return err
	}
	callCtx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(gate, func() { cancel(ErrOpen) })
	defer stop()
	defer cancel(nil)
	if gate.Err() != nil {
		return ErrOpen
	}
	outcome, err := call(callCtx)
	if err != nil && errors.Is(context.Cause(callCtx), ErrOpen) {
		return ErrOpen
	}
	b.complete(ctx, gate, outcome)
	return err
}

// IsOpen lets the retry loop skip backoff when a failed call just opened the
// circuit. Admission after the cooldown is evaluated by Do.
func (b *Breaker) IsOpen() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == open
}

func (b *Breaker) acquire(ctx context.Context) (context.Context, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == open {
		if time.Since(b.openedAt) < b.cfg.OpenTimeout {
			return nil, ErrOpen
		}
		b.gate, b.stopGate = context.WithCancel(b.base)
		b.transition(ctx, halfOpen)
	}
	if b.state == halfOpen {
		// Reserve only as many probes as are needed to close the circuit.
		if b.probes >= b.cfg.SuccessThreshold-b.successes {
			return nil, ErrProbeLimit
		}
		b.probes++
	}
	return b.gate, nil
}

func (b *Breaker) complete(ctx, gate context.Context, outcome Outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if gate != b.gate || b.state == open {
		return
	}
	if b.state == closed {
		switch outcome {
		case Success:
			b.failures = 0
		case Failure:
			b.failures++
			if b.failures >= b.cfg.FailureThreshold {
				b.trip(ctx)
			}
		case Ignored:
		}
		return
	}
	b.probes--
	switch outcome {
	case Failure:
		b.trip(ctx)
	case Success:
		b.successes++
		if b.successes == b.cfg.SuccessThreshold {
			b.failures, b.successes = 0, 0
			b.transition(ctx, closed)
		}
	case Ignored:
	}
}

func (b *Breaker) trip(ctx context.Context) {
	b.openedAt = time.Now()
	b.failures, b.successes, b.probes = 0, 0, 0
	b.transition(ctx, open)
	b.stopGate()
}

func (b *Breaker) transition(ctx context.Context, next state) {
	from := b.state
	b.state = next
	b.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("from", string(from)), attribute.String("to", string(next))))
}

func (b *Breaker) observeState(_ context.Context, observer metric.Int64Observer) error {
	b.mu.Lock()
	current := b.state
	b.mu.Unlock()
	for _, s := range []state{closed, open, halfOpen} {
		var value int64
		if current == s {
			value = 1
		}
		observer.Observe(value, metric.WithAttributes(attribute.String("state", string(s))))
	}
	return nil
}
