package outbox

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type measurements struct {
	pending   metric.Int64Gauge
	published metric.Int64Counter
	age       metric.Float64Histogram
}

func newMeasurements(meter metric.Meter) (measurements, error) {
	pending, err := meter.Int64Gauge("tripgo.outbox.pending", metric.WithUnit("{event}"))
	if err != nil {
		return measurements{}, fmt.Errorf("create outbox pending gauge: %w", err)
	}
	published, err := meter.Int64Counter("tripgo.outbox.published", metric.WithUnit("{event}"))
	if err != nil {
		return measurements{}, fmt.Errorf("create outbox publications counter: %w", err)
	}
	age, err := meter.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s"))
	if err != nil {
		return measurements{}, fmt.Errorf("create outbox age histogram: %w", err)
	}
	return measurements{pending: pending, published: published, age: age}, nil
}

func (m measurements) recordResults(ctx context.Context, counts batchCounts) {
	if counts.ok > 0 {
		m.published.Add(ctx, counts.ok, metric.WithAttributes(attribute.String("result", "ok")))
	}
	if counts.failed > 0 {
		m.published.Add(ctx, counts.failed, metric.WithAttributes(attribute.String("result", "error")))
	}
}

func (m measurements) recordBacklog(ctx context.Context, pending int64, oldestAge float64) {
	m.pending.Record(ctx, pending)
	m.age.Record(ctx, oldestAge)
}
