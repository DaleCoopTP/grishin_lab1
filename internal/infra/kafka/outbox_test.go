package kafka_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/outbox"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/kafka"
)

func TestPublishOutboxPreservesEventIdentity(t *testing.T) {
	producer := NewMockrecordProducer(gomock.NewController(t))
	event := outbox.Event{
		ID: uuid.New(), AggregateID: uuid.New(), Type: eventType,
		Payload: []byte(`{"test":true}`), CreatedAt: time.Now().UTC(),
	}
	producer.EXPECT().TryProduce(gomock.Any(), gomock.Any(), gomock.Any()).
		Do(func(_ context.Context, record *kgo.Record, confirm func(*kgo.Record, error)) {
			headers := make(map[string]string, len(record.Headers))
			for _, header := range record.Headers {
				headers[header.Key] = string(header.Value)
			}
			if record.Topic != eventsTopic || string(record.Key) != event.AggregateID.String() ||
				string(record.Value) != string(event.Payload) || !record.Timestamp.Equal(event.CreatedAt) ||
				headers["event_id"] != event.ID.String() || headers["event_type"] != event.Type ||
				headers["content-type"] != eventContentType {
				t.Errorf("unexpected record: %+v", record)
			}
			confirm(record, nil)
		})
	if err := kafka.PublishOutbox(t.Context(), producer, eventsTopic, event, noop.NewTracerProvider().Tracer("test")); err != nil {
		t.Fatal(err)
	}
}
