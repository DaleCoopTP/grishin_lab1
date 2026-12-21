package ratelimit

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newBucket(t *testing.T, rps float64, burst int) *Bucket {
	t.Helper()
	b, err := New(rps, burst, "test", noop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRefillRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBucket(t, 10, 1)
		if err := b.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second+time.Millisecond)
		defer cancel()
		for i := 1; i <= 10; i++ {
			if err := b.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			if got, want := time.Since(start), time.Duration(i)*100*time.Millisecond; got != want {
				t.Fatalf("token %d arrived after %s, want %s", i, got, want)
			}
		}
		if err := b.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("one second after draining the bucket: got %v, want deadline", err)
		}
	})
}

func TestIdleRefillStopsAtBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBucket(t, 10, 3)
		for range 3 {
			if err := b.Wait(t.Context()); err != nil {
				t.Fatal(err)
			}
		}

		<-time.After(time.Second)
		start := time.Now()
		for range 3 {
			if err := b.Wait(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if got := time.Since(start); got != 0 {
			t.Errorf("burst should be immediate, took %s", got)
		}
		if err := b.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := time.Since(start); got != 100*time.Millisecond {
			t.Errorf("fourth token arrived after %s, want 100ms", got)
		}
	})
}

func TestConcurrentWaiters(t *testing.T) {
	const waiters, burst = 100, 8
	synctest.Test(t, func(t *testing.T) {
		b := newBucket(t, 10, burst)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		results := make(chan error, waiters)
		for range waiters {
			go func() { results <- b.Wait(ctx) }()
		}
		synctest.Wait()
		cancel()

		allowed := 0
		for range waiters {
			switch err := <-results; {
			case err == nil:
				allowed++
			case errors.Is(err, context.Canceled):
			default:
				t.Fatalf("unexpected result: %v", err)
			}
		}
		if allowed != burst {
			t.Fatalf("%d waiters acquired a token, want %d", allowed, burst)
		}
		start := time.Now()
		if err := b.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != 100*time.Millisecond {
			t.Errorf("canceled waiters affected the next token: arrived after %s", elapsed)
		}
	})
}

func TestDecisionMetric(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		defer func() {
			if err := provider.Shutdown(t.Context()); err != nil {
				t.Error(err)
			}
		}()
		b, err := New(1, 1, "test", provider.Meter("test"), slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		if err := b.Wait(cancelled); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled context: %v", err)
		}
		deadline, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		if err := b.Wait(deadline); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expired deadline: %v", err)
		}
		if err := b.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		var collected metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &collected); err != nil {
			t.Fatal(err)
		}
		got := make(map[string]int64)
		for _, scope := range collected.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name != decisionsMetric {
					continue
				}
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					t.Fatalf("unexpected metric type %T", m.Data)
				}
				for _, pt := range sum.DataPoints {
					if op, _ := pt.Attributes.Value("operation"); op.AsString() != "test" {
						t.Errorf("unexpected operation: %v", op)
					}
					if value, ok := pt.Attributes.Value("result"); ok {
						got[value.AsString()] += pt.Value
					}
				}
			}
		}
		if len(got) != 2 || got["allowed"] != 1 || got["throttled"] != 2 {
			t.Errorf("decisions = %v, want one immediate and two throttled calls", got)
		}
	})
}

func TestRejectsInvalidLimits(t *testing.T) {
	for _, tt := range []struct {
		rps   float64
		burst int
	}{
		{0, 1},
		{-1, 1},
		{math.Inf(1), 1},
		{math.NaN(), 1},
		{1, 0},
	} {
		if _, err := New(tt.rps, tt.burst, "test", noop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler)); err == nil {
			t.Errorf("accepted RPS=%g and burst=%d", tt.rps, tt.burst)
		}
	}
}
