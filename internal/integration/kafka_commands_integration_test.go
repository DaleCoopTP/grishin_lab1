//go:build integration

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/DaleCoopTP/grishin_lab1/internal/consumer/tripcommands"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/kafka"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/postgres"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/retry"
)

func TestKafkaCommands(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	tracer := tp.Tracer("test")
	queryTracer, err := postgres.NewQueryTracer(tp, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	usecases, pool := testTracedUsecases(t, queryTracer)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	broker, err := redpanda.Run(ctx, "docker.redpanda.com/redpandadata/redpanda:v25.3.11")
	testcontainers.CleanupContainer(t, broker)
	if err != nil {
		t.Fatal(err)
	}
	addr, err := broker.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatal(err)
	}

	const (
		commands = "trip.commands.v1"
		dlq      = "trip.commands.v1.dlq"
		group    = "trip-service"
		timeout  = 3 * time.Second
	)
	client, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	policy, err := retry.New(retry.Config{
		MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: 0.2,
	}, noop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kafka.NewProducer([]string{addr}, timeout, policy)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	publisher := kafka.NewPublisher(producer, policy)
	admin := kadm.NewClient(client)
	if _, err := admin.CreateTopic(ctx, 3, 1, nil, commands); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.CreateTopic(ctx, 1, 1, nil, dlq); err != nil {
		t.Fatal(err)
	}

	firstID, busyID, nextID := uuid.New(), uuid.New(), uuid.New()
	firstDriver, nextDriver := uuid.New(), uuid.New()
	cleanupDriver(t, pool, firstDriver)
	cleanupDriver(t, pool, nextDriver)
	broken := []byte("{")
	first := commandRecord(commands, firstID, firstDriver)
	duplicate := *first
	oldTimestamp := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)
	records := []*kgo.Record{
		first,
		&duplicate,
		{Topic: commands, Key: []byte(firstDriver.String()), Value: broken, Timestamp: oldTimestamp, Headers: []kgo.RecordHeader{
			{Key: "traceparent", Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")},
			{Key: "tracestate", Value: []byte("test=original")},
		}},
		commandRecord(commands, busyID, firstDriver),
		commandRecord(commands, nextID, nextDriver),
	}
	publishCtx, parent := tracer.Start(ctx, "send test command")
	err = kafka.PublishTraced(publishCtx, client, first, tracer)
	parent.End()
	if err != nil {
		t.Fatal(err)
	}
	if err := client.ProduceSync(ctx, records[1:]...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	meter := mp.Meter("test")
	var badPublishAttempts atomic.Int32
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	handler, err := tripcommands.New(usecases.create, func(ctx context.Context, record *kgo.Record) error {
		if bytes.Equal(record.Value, broken) && badPublishAttempts.Add(1) == 1 {
			return errors.New("DLQ write not confirmed")
		}
		return publisher.Publish(ctx, record)
	}, dlq, timeout, logger, meter)
	if err != nil {
		t.Fatal(err)
	}
	registration, err := kafka.ObserveConsumerLag(meter, client, group, commands, timeout)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := registration.Unregister(); err != nil {
			t.Error(err)
		}
	}()
	stop := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: []string{addr}, Group: group, Topic: commands,
		Workers: 3, RequestTimeout: timeout, ReconnectDelay: 20 * time.Millisecond,
	}, handler.Handle, logger, tracer).Start(ctx)
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := stop(stopCtx); err != nil {
			t.Error(err)
		}
	}()
	awaitCommandOffset(t, ctx, admin, group, commands, int64(len(records)))

	var trips, processed int
	const query = `
		SELECT (SELECT count(*) FROM trips WHERE driver_id IN ($1, $2)),
		       (SELECT count(*) FROM processed_commands WHERE command_id IN ($3, $4, $5))`
	if err := pool.QueryRow(ctx, query, firstDriver, nextDriver, firstID, busyID, nextID).Scan(&trips, &processed); err != nil {
		t.Fatal(err)
	}
	if trips != 2 || processed != 2 || badPublishAttempts.Load() != 2 {
		t.Fatalf("got %d trips, %d processed commands, %d DLQ attempts", trips, processed, badPublishAttempts.Load())
	}
	assertCommandDLQ(t, ctx, addr, dlq, records[2:4])
	assertConsumerMetrics(t, ctx, reader)
	assertKafkaTrace(t, spans.Ended(), parent.SpanContext())
}

func assertKafkaTrace(t *testing.T, spans []sdktrace.ReadOnlySpan, root trace.SpanContext) {
	t.Helper()
	var publish, consume sdktrace.ReadOnlySpan
	for _, span := range spans {
		if span.SpanContext().TraceID() != root.TraceID() {
			continue
		}
		switch span.Name() {
		case "publish":
			publish = span
		case "consume":
			consume = span
		}
	}
	if publish == nil || consume == nil || publish.SpanKind() != trace.SpanKindProducer || consume.SpanKind() != trace.SpanKindConsumer ||
		publish.Parent().SpanID() != root.SpanID() ||
		consume.Parent().SpanID() != publish.SpanContext().SpanID() || !consume.Parent().IsRemote() {
		t.Fatalf("missing linked publish and consume spans for trace %s", root.TraceID())
	}
	for _, span := range spans {
		parent := span.Parent()
		if parent.TraceID() == root.TraceID() && parent.SpanID() == consume.SpanContext().SpanID() {
			attrs := attribute.NewSet(span.Attributes()...)
			collection, _ := attrs.Value("db.collection.name")
			operation, _ := attrs.Value("db.operation.name")
			if collection.AsString() == "trips" && operation.AsString() == "INSERT" {
				return
			}
		}
	}
	t.Fatalf("missing database span under consume for trace %s", root.TraceID())
}

func commandRecord(topic string, id, driver uuid.UUID) *kgo.Record {
	body := fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":1,"longitude":2},"end_point":{"latitude":3,"longitude":4},"price":45,"issued_at":"2026-04-02T10:00:00Z"}`, id, uuid.New(), driver)
	return &kgo.Record{Topic: topic, Key: []byte(driver.String()), Value: []byte(body)}
}

func awaitCommandOffset(t *testing.T, ctx context.Context, admin *kadm.Client, group, topic string, offset int64) {
	t.Helper()
	ticker := time.NewTicker(35 * time.Millisecond)
	defer ticker.Stop()
	for {
		requestCtx, cancel := context.WithTimeout(ctx, time.Second)
		offsets, err := admin.FetchOffsets(requestCtx, group)
		cancel()
		if commit, ok := offsets.Lookup(topic, 0); err == nil && ok && commit.Err == nil && commit.At == offset {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("offset %d not committed: %v, last read %v", offset, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

func assertCommandDLQ(t *testing.T, ctx context.Context, addr, topic string, originals []*kgo.Record) {
	t.Helper()
	reader, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		topic: {0: kgo.NewOffset().AtStart()},
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	reasons := []string{"invalid_json", "driver_busy"}
	for i, original := range originals {
		fetches := reader.PollRecords(ctx, 1)
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}
		records := fetches.Records()
		if len(records) != 1 {
			t.Fatalf("got %d DLQ records, want 1", len(records))
		}
		record := records[0]
		if !bytes.Equal(record.Key, original.Key) || !bytes.Equal(record.Value, original.Value) || record.Timestamp.UnixMilli() != original.Timestamp.UnixMilli() {
			t.Fatalf("DLQ record %d differs from its original", i)
		}
		headers := make(map[string]string, len(record.Headers))
		for _, header := range record.Headers {
			headers[header.Key] = string(header.Value)
		}
		for _, header := range original.Headers {
			if headers[header.Key] != string(header.Value) {
				t.Fatalf("DLQ changed original header %q", header.Key)
			}
		}
		if headers["dlq.reason"] != reasons[i] || headers["dlq.original_offset"] != fmt.Sprint(original.Offset) {
			t.Fatalf("unexpected DLQ headers: %v", headers)
		}
	}
}

func assertConsumerMetrics(t *testing.T, ctx context.Context, reader *sdkmetric.ManualReader) {
	t.Helper()
	var collected metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &collected); err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{"ok": 2, "duplicate": 1, "dlq": 2}
	lagSeen := false
	for _, scope := range collected.ScopeMetrics {
		for _, measurement := range scope.Metrics {
			switch measurement.Name {
			case "tripgo.commands.consumed":
				for _, pt := range measurement.Data.(metricdata.Sum[int64]).DataPoints {
					result, ok := pt.Attributes.Value("result")
					if !ok || pt.Value != want[result.AsString()] {
						t.Fatalf("unexpected result metric: %+v", pt)
					}
					delete(want, result.AsString())
				}
			case "tripgo.consumer.lag":
				pts := measurement.Data.(metricdata.Gauge[int64]).DataPoints
				lagSeen = len(pts) == 1 && pts[0].Value == 0
			}
		}
	}
	if len(want) != 0 || !lagSeen {
		t.Fatalf("missing result counters %v or zero lag: %+v", want, collected)
	}
}
