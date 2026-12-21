package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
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
