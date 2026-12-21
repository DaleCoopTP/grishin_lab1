package kafka_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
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

func TestOutboxSenderRecordsKafkaResult(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	producer := NewMockrecordProducer(gomock.NewController(t))
	sender, err := kafka.NewOutboxSender(producer, eventsTopic, noop.NewTracerProvider().Tracer("test"), provider.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	brokerErr := errors.New("broker unavailable")
	for _, result := range []error{nil, brokerErr} {
		producer.EXPECT().TryProduce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, record *kgo.Record, confirm func(*kgo.Record, error)) { confirm(record, result) })
		if err := sender(t.Context(), outbox.Event{Type: eventType}); !errors.Is(err, result) {
			t.Fatalf("sender returned %v, want %v", err, result)
		}
	}
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &collected); err != nil {
		t.Fatal(err)
	}
	if len(collected.ScopeMetrics) != 1 || len(collected.ScopeMetrics[0].Metrics) != 2 {
		t.Fatalf("unexpected publication metrics: %+v", collected)
	}
	for _, m := range collected.ScopeMetrics[0].Metrics {
		switch m.Name {
		case "tripgo.events.published":
			counts := make(map[string]int64)
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := point.Attributes.Value("result")
				counts[result.AsString()] = point.Value
			}
			if counts["ok"] != 1 || counts["error"] != 1 {
				t.Errorf("unexpected publication results: %v", counts)
			}
		case "messaging.publish.duration":
			points := m.Data.(metricdata.Histogram[float64]).DataPoints
			if len(points) != 1 || points[0].Count != 2 {
				t.Errorf("unexpected duration measurements: %+v", points)
			}
		default:
			t.Errorf("unexpected publication metric: %s", m.Name)
		}
	}
}
