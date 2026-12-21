package kafka_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/kafka"
)

const (
	eventsTopic      = "trip.events.v1"
	eventType        = "trip.completed"
	eventContentType = "application/json"
)

func TestCompletedPublishesContractRecord(t *testing.T) {
	finished := time.Date(2026, time.April, 2, 13, 15, 0, 0, time.FixedZone("MSK", 3*3600))
	value := trip.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 3_000_000_000,
		Status: trip.StatusCompleted, StartedAt: finished.Add(-15 * time.Minute), FinishedAt: &finished,
	}
	brokerErr := errors.New("broker unavailable")
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "ok"},
		{name: "error", err: brokerErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer := NewMockrecordProducer(gomock.NewController(t))
			events, reader, logs := newTripEvents(t, producer, time.Second)
			before := time.Now().UTC()
			producer.EXPECT().TryProduce(gomock.Any(), gomock.Any(), gomock.Any()).
				Do(func(ctx context.Context, record *kgo.Record, confirm func(*kgo.Record, error)) {
					if _, ok := ctx.Deadline(); !ok || ctx.Err() != nil {
						t.Errorf("expected a live publish context with a deadline, got %v", ctx.Err())
					}
					assertCompletedRecord(t, record, value, before)
					confirm(record, tc.err)
				})

			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			events.Completed(ctx, value)

			assertPublicationMetrics(t, reader, tc.name)
			if tc.err == nil && logs.Len() != 0 {
				t.Fatalf("unexpected log: %s", logs)
			}
			if tc.err != nil && (!strings.Contains(logs.String(), `"level":"ERROR"`) || !strings.Contains(logs.String(), tc.err.Error())) {
				t.Fatalf("publication error was not logged: %s", logs)
			}
		})
	}
}

func TestCompletedStopsWaitingForKafka(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := NewMockrecordProducer(gomock.NewController(t))
		events, reader, logs := newTripEvents(t, producer, 20*time.Millisecond)
		finished := time.Now().UTC()
		value := trip.Trip{ID: uuid.New(), Status: trip.StatusCompleted, StartedAt: finished.Add(-time.Minute), FinishedAt: &finished}
		var confirm func(*kgo.Record, error)
		producer.EXPECT().TryProduce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, _ *kgo.Record, complete func(*kgo.Record, error)) { confirm = complete })

		events.Completed(t.Context(), value)

		assertPublicationMetrics(t, reader, "error")
		if !strings.Contains(logs.String(), context.DeadlineExceeded.Error()) {
			t.Fatalf("publication deadline was not logged: %s", logs)
		}
		// franz-go can finish an in-flight request after the caller stops waiting.
		done := make(chan struct{})
		go func() {
			confirm(nil, nil)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("late acknowledgement blocked the producer callback")
		}
	})
}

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

func newTripEvents(t *testing.T, producer *MockrecordProducer, timeout time.Duration) (*kafka.TripEvents, *sdkmetric.ManualReader, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	publisher := kafka.NewPublisher(producer, testPublishPolicy(t))
	events, err := kafka.NewTripEvents(publisher.Publish, eventsTopic, timeout, slog.New(slog.NewJSONHandler(&logs, nil)), meter, noop.NewTracerProvider().Tracer("test"))
	if err != nil {
		t.Fatal(err)
	}
	return events, reader, &logs
}

func assertCompletedRecord(t *testing.T, record *kgo.Record, want trip.Trip, before time.Time) {
	t.Helper()
	var body struct {
		EventID    uuid.UUID `json:"event_id"`
		EventType  string    `json:"event_type"`
		TripID     uuid.UUID `json:"trip_id"`
		UserID     uuid.UUID `json:"user_id"`
		DriverID   uuid.UUID `json:"driver_id"`
		Price      int64     `json:"price"`
		StartedAt  time.Time `json:"started_at"`
		FinishedAt time.Time `json:"finished_at"`
		OccurredAt time.Time `json:"occurred_at"`
	}
	decoder := json.NewDecoder(bytes.NewReader(record.Value))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body.EventID == uuid.Nil || body.EventType != eventType || body.TripID != want.ID ||
		body.UserID != want.UserID || body.DriverID != want.DriverID || body.Price != want.Price ||
		body.StartedAt != want.StartedAt.UTC() || body.FinishedAt != want.FinishedAt.UTC() ||
		body.OccurredAt.Before(before) || body.OccurredAt.After(time.Now()) || body.OccurredAt.Location() != time.UTC {
		t.Fatalf("unexpected event: %+v", body)
	}
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	if record.Topic != eventsTopic || string(record.Key) != want.ID.String() || !record.Timestamp.Equal(body.OccurredAt) ||
		len(record.Headers) != 3 || headers["event_type"] != eventType || headers["event_id"] != body.EventID.String() ||
		headers["content-type"] != eventContentType {
		t.Fatalf("unexpected Kafka record metadata: topic=%q key=%q headers=%v timestamp=%v", record.Topic, record.Key, headers, record.Timestamp)
	}
}

func assertPublicationMetrics(t *testing.T, reader *sdkmetric.ManualReader, result string) {
	t.Helper()
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &collected); err != nil {
		t.Fatal(err)
	}
	if len(collected.ScopeMetrics) != 1 || len(collected.ScopeMetrics[0].Metrics) != 2 {
		t.Fatalf("expected two producer metrics, got %+v", collected)
	}
	for _, measurement := range collected.ScopeMetrics[0].Metrics {
		switch measurement.Name {
		case "tripgo.events.published":
			want := attribute.NewSet(attribute.String("event_type", eventType), attribute.String("result", result))
			data, ok := measurement.Data.(metricdata.Sum[int64])
			if pts := data.DataPoints; !ok || len(pts) != 1 || pts[0].Value != 1 || !pts[0].Attributes.Equals(&want) {
				t.Fatalf("event counter = %+v", measurement)
			}
		case "messaging.publish.duration":
			want := attribute.NewSet(attribute.String("messaging.destination.name", eventsTopic))
			data, ok := measurement.Data.(metricdata.Histogram[float64])
			if pts := data.DataPoints; !ok || len(pts) != 1 || pts[0].Count != 1 || !pts[0].Attributes.Equals(&want) {
				t.Fatalf("publish duration = %+v", measurement)
			}
		default:
			t.Fatalf("unexpected producer metric %s", measurement.Name)
		}
	}
}
