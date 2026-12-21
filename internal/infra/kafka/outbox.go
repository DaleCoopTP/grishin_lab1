package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/outbox"
)

// PublishOutbox submits one event. The outbox worker persists the backoff for
// failures so it can release its PostgreSQL locks before waiting.
func PublishOutbox(ctx context.Context, producer recordProducer, topic string, event outbox.Event, tracer trace.Tracer) error {
	record := &kgo.Record{
		Topic: topic,
		Key:   []byte(event.AggregateID.String()),
		Value: event.Payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.Type)},
			{Key: "event_id", Value: []byte(event.ID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
		Timestamp: event.CreatedAt,
	}
	return PublishTraced(ctx, producer, record, tracer)
}

// NewOutboxSender records the existing Kafka publication metrics for the
// attempts now made by the background worker.
func NewOutboxSender(producer recordProducer, topic string, tracer trace.Tracer, meter metric.Meter) (func(context.Context, outbox.Event) error, error) {
	count, err := meter.Int64Counter("tripgo.events.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("create published events counter: %w", err)
	}
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create Kafka publish duration histogram: %w", err)
	}
	dest := metric.WithAttributes(attribute.String("messaging.destination.name", topic))
	return func(ctx context.Context, event outbox.Event) error {
		started := time.Now()
		err := PublishOutbox(ctx, producer, topic, event, tracer)
		duration.Record(ctx, time.Since(started).Seconds(), dest)
		result := "ok"
		if err != nil {
			result = "error"
		}
		count.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", event.Type), attribute.String("result", result)))
		return err
	}, nil
}
