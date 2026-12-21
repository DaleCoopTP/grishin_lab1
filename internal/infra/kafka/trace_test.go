package kafka_test

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/grishin_lab1/internal/infra/kafka"
)

const (
	eventsTopic      = "trip.events.v1"
	eventType        = "trip.completed"
	eventContentType = "application/json"
)

func TestPublishTracedReplacesOldTraceHeaders(t *testing.T) {
	const traceParent = "traceparent"
	spans := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test")
	producer := NewMockrecordProducer(gomock.NewController(t))
	record := &kgo.Record{Topic: eventsTopic, Headers: []kgo.RecordHeader{
		{Key: traceParent, Value: []byte("old")},
		{Key: "content-type", Value: []byte(eventContentType)},
		{Key: "tracestate", Value: []byte("test=old")},
		{Key: traceParent, Value: []byte("duplicate")},
	}}
	producer.EXPECT().TryProduce(gomock.Any(), record, gomock.Any()).
		Do(func(_ context.Context, record *kgo.Record, confirm func(*kgo.Record, error)) { confirm(record, nil) })
	if err := kafka.PublishTraced(t.Context(), producer, record, tracer); err != nil {
		t.Fatal(err)
	}
	span := spans.Ended()[0].SpanContext()
	want := "00-" + span.TraceID().String() + "-" + span.SpanID().String() + "-01"
	if len(record.Headers) != 2 || record.Headers[0].Key != "content-type" || string(record.Headers[0].Value) != eventContentType ||
		record.Headers[1].Key != traceParent || string(record.Headers[1].Value) != want {
		t.Fatalf("unexpected Kafka headers: %v", record.Headers)
	}
}
