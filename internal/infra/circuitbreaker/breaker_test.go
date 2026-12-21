package circuitbreaker_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"

	"github.com/DaleCoopTP/grishin_lab1/internal/infra/circuitbreaker"
)

const cooldown = time.Second

var errUnavailable = errors.New("push unavailable")

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newBreaker(t *testing.T, meter metric.Meter) *circuitbreaker.Breaker {
	t.Helper()
	b, err := circuitbreaker.New(t.Context(), circuitbreaker.Config{FailureThreshold: 2, OpenTimeout: cooldown, SuccessThreshold: 2}, meter)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func fail(context.Context) (circuitbreaker.Outcome, error) {
	return circuitbreaker.Failure, errUnavailable
}

func succeed(context.Context) (circuitbreaker.Outcome, error) {
	return circuitbreaker.Success, nil
}

func triggerOpen(t *testing.T, b *circuitbreaker.Breaker) {
	t.Helper()
	for range 2 {
		if err := b.Do(t.Context(), fail); !errors.Is(err, errUnavailable) {
			t.Fatalf("failed attempt returned %v, want upstream error", err)
		}
	}
}

func expectBlocked(t *testing.T, b *circuitbreaker.Breaker, want error) {
	t.Helper()
	err := b.Do(t.Context(), func(context.Context) (circuitbreaker.Outcome, error) {
		t.Error("attempt admitted while circuit was blocked")
		return circuitbreaker.Ignored, nil
	})
	if !errors.Is(err, want) {
		t.Errorf("blocked attempt returned %v, want %v", err, want)
	}
}

func TestBreakerOpensProbesAndCloses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		b := newBreaker(t, provider.Meter("test"))
		t.Cleanup(func() {
			if err := provider.Shutdown(context.WithoutCancel(t.Context())); err != nil {
				t.Error(err)
			}
		})

		assertState(t, reader, "closed")
		triggerOpen(t, b)
		assertState(t, reader, "open")
		expectBlocked(t, b, circuitbreaker.ErrOpen)
		<-time.After(cooldown)
		if err := b.Do(t.Context(), succeed); err != nil {
			t.Fatal(err)
		}
		assertState(t, reader, "half-open")
		if err := b.Do(t.Context(), succeed); err != nil {
			t.Fatal(err)
		}
		assertState(t, reader, "closed")
		assertTransitions(t, reader)
	})
}

func TestFailedProbeReopensAndCancelsOtherProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBreaker(t, noop.NewMeterProvider().Meter("test"))
		triggerOpen(t, b)
		<-time.After(cooldown)

		active := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			result <- b.Do(t.Context(), func(ctx context.Context) (circuitbreaker.Outcome, error) {
				close(active)
				<-ctx.Done()
				return circuitbreaker.Ignored, ctx.Err()
			})
		}()
		<-active
		entered, failed := make(chan struct{}), make(chan struct{})
		probe := make(chan error, 1)
		go func() {
			probe <- b.Do(t.Context(), func(ctx context.Context) (circuitbreaker.Outcome, error) {
				close(entered)
				<-failed
				return fail(ctx)
			})
		}()
		<-entered
		expectBlocked(t, b, circuitbreaker.ErrProbeLimit)
		close(failed)
		if err := <-probe; !errors.Is(err, errUnavailable) {
			t.Fatalf("failure of probe was lost: %v", err)
		}
		if err := <-result; !errors.Is(err, circuitbreaker.ErrOpen) {
			t.Fatalf("other probe was not canceled: %v", err)
		}
		expectBlocked(t, b, circuitbreaker.ErrOpen)
		<-time.After(cooldown - time.Millisecond)
		expectBlocked(t, b, circuitbreaker.ErrOpen)
		<-time.After(time.Millisecond)
		for range 2 {
			if err := b.Do(t.Context(), succeed); err != nil {
				t.Fatal(err)
			}
		}
		if b.IsOpen() {
			t.Fatal("circuit should close after two new successful probes")
		}
	})
}

func TestBreakerIgnoresLocalRejectionsAndResetsFailuresOnSuccess(t *testing.T) {
	b := newBreaker(t, noop.NewMeterProvider().Meter("test"))
	if err := b.Do(t.Context(), fail); !errors.Is(err, errUnavailable) {
		t.Fatal(err)
	}
	for range 5 {
		err := b.Do(t.Context(), func(context.Context) (circuitbreaker.Outcome, error) {
			return circuitbreaker.Ignored, context.Canceled
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	if err := b.Do(t.Context(), succeed); err != nil {
		t.Fatal(err)
	}
	if err := b.Do(t.Context(), fail); !errors.Is(err, errUnavailable) {
		t.Fatal(err)
	}
	if b.IsOpen() {
		t.Fatal("ignored attempts or failures before a success opened the circuit")
	}
}

func assertState(t *testing.T, reader *sdkmetric.ManualReader, want string) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "tripgo.push.circuit_breaker.state" {
				continue
			}
			points := m.Data.(metricdata.Gauge[int64]).DataPoints
			if len(points) != 3 {
				t.Fatalf("expected one point per breaker state, got %v", points)
			}
			for _, point := range points {
				state, _ := point.Attributes.Value("state")
				if (state.AsString() == want) != (point.Value == 1) {
					t.Errorf("state %q = %d, want active state %q", state.AsString(), point.Value, want)
				}
			}
			return
		}
	}
	t.Fatal("missing circuit breaker state metric")
}

func assertTransitions(t *testing.T, reader *sdkmetric.ManualReader) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	counts := make(map[[2]string]int64)
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "tripgo.push.circuit_breaker.transitions" {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				from, _ := point.Attributes.Value("from")
				to, _ := point.Attributes.Value("to")
				counts[[2]string{from.AsString(), to.AsString()}] = point.Value
			}
		}
	}
	for _, step := range [][2]string{{"closed", "open"}, {"open", "half-open"}, {"half-open", "closed"}} {
		if counts[step] != 1 {
			t.Errorf("transition %v counted %d times, want one", step, counts[step])
		}
	}
}
