package outbox_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/outbox"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/retry"
	worker "github.com/DaleCoopTP/grishin_lab1/internal/worker/outbox"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newWorker(t *testing.T, repo *Mockrepository, publish func(context.Context, outbox.Event) error, meter metric.Meter) *worker.Worker {
	t.Helper()
	tx := NewMocktxManager(gomock.NewController(t))
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return fn(ctx)
	})
	logger := slog.New(slog.DiscardHandler)
	policy, err := retry.New(retry.Config{
		MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: 0.2,
	}, noop.NewMeterProvider().Meter("test"), logger)
	if err != nil {
		t.Fatal(err)
	}
	cfg := worker.Config{PollInterval: time.Second, BatchSize: 10, PublishTimeout: 3 * time.Second}
	w, err := worker.New(cfg, tx, repo, publish, policy, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestOutboxRecordsBatchResultsAndBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := sdkmetric.NewManualReader()
		meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		defer func() {
			if err := meterProvider.Shutdown(t.Context()); err != nil {
				t.Error(err)
			}
		}()
		repo := NewMockrepository(gomock.NewController(t))
		ok, failed := outbox.Event{ID: uuid.New()}, outbox.Event{ID: uuid.New(), Attempts: 2}
		brokerErr := errors.New("broker unavailable")
		w := newWorker(t, repo, func(_ context.Context, event outbox.Event) error {
			if event.ID == failed.ID {
				return brokerErr
			}
			return nil
		}, meterProvider.Meter("test"))
		gomock.InOrder(
			repo.EXPECT().LockReady(gomock.Any(), 10).Return([]outbox.Event{ok, failed}, nil),
			repo.EXPECT().MarkPublished(gomock.Any(), ok.ID).Return(nil),
			repo.EXPECT().Reschedule(gomock.Any(), failed.ID, brokerErr.Error(), gomock.Any()).
				DoAndReturn(func(_ context.Context, _ uuid.UUID, _ string, delay time.Duration) error {
					if delay < 320*time.Millisecond || delay > 480*time.Millisecond {
						t.Errorf("third retry delay = %s, want 320–480ms", delay)
					}
					return nil
				}),
			repo.EXPECT().Backlog(gomock.Any()).Return(int64(1), 4.0, nil),
		)
		if err := w.PublishBatch(t.Context()); err != nil {
			t.Fatal(err)
		}
		assertMetrics(t, reader)
	})
}

func assertMetrics(t *testing.T, reader *sdkmetric.ManualReader) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	if len(data.ScopeMetrics) != 1 || len(data.ScopeMetrics[0].Metrics) != 3 {
		t.Fatalf("want three outbox metrics, got %+v", data)
	}
	for _, m := range data.ScopeMetrics[0].Metrics {
		switch m.Name {
		case "tripgo.outbox.pending":
			gauge, ok := m.Data.(metricdata.Gauge[int64])
			if !ok || len(gauge.DataPoints) != 1 || gauge.DataPoints[0].Value != 1 {
				t.Errorf("unexpected pending gauge: %+v", m)
			}
		case "tripgo.outbox.age":
			histogram, ok := m.Data.(metricdata.Histogram[float64])
			if !ok || len(histogram.DataPoints) != 1 || histogram.DataPoints[0].Count != 1 || histogram.DataPoints[0].Sum != 4 {
				t.Errorf("unexpected age histogram: %+v", m)
			}
		case "tripgo.outbox.published":
			counter, ok := m.Data.(metricdata.Sum[int64])
			if !ok || len(counter.DataPoints) != 2 {
				t.Fatalf("unexpected publications counter: %+v", m)
			}
			counts := make(map[string]int64)
			for _, point := range counter.DataPoints {
				result, _ := point.Attributes.Value("result")
				counts[result.AsString()] = point.Value
			}
			if counts["ok"] != 1 || counts["error"] != 1 {
				t.Errorf("unexpected publication results: %v", counts)
			}
		default:
			t.Errorf("unexpected metric %q", m.Name)
		}
	}
}

func TestOutboxKeepsTimeToStoreFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := NewMockrepository(gomock.NewController(t))
		first, next := outbox.Event{ID: uuid.New()}, outbox.Event{ID: uuid.New()}
		start := time.Now()
		w := newWorker(t, repo, func(ctx context.Context, event outbox.Event) error {
			if event.ID != first.ID {
				t.Errorf("started publication of %s after the batch budget expired", event.ID)
			}
			<-ctx.Done()
			return ctx.Err()
		}, noop.NewMeterProvider().Meter("test"))
		gomock.InOrder(
			repo.EXPECT().LockReady(gomock.Any(), 10).Return([]outbox.Event{first, next}, nil),
			repo.EXPECT().Reschedule(gomock.Any(), first.ID, context.DeadlineExceeded.Error(), gomock.Any()).
				DoAndReturn(func(ctx context.Context, _ uuid.UUID, _ string, _ time.Duration) error {
					if time.Since(start) != time.Second || ctx.Err() != nil {
						t.Errorf("reschedule at %s with transaction error %v", time.Since(start), ctx.Err())
					}
					return nil
				}),
			repo.EXPECT().Backlog(gomock.Any()).Return(int64(2), 1.0, nil),
		)
		if err := w.PublishBatch(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestOutboxStopsDuringInFlightPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := NewMockrepository(gomock.NewController(t))
		repo.EXPECT().LockReady(gomock.Any(), 10).Return([]outbox.Event{{ID: uuid.New()}}, nil)
		started := make(chan struct{})
		w := newWorker(t, repo, func(ctx context.Context, _ outbox.Event) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}, noop.NewMeterProvider().Meter("test"))

		stop := w.Start(t.Context())
		<-started
		if err := stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
