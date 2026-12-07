package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func NewProducer(brokers []string, timeout time.Duration) (*kgo.Client, error) {
	// Publish is bounded by the caller's context. RecordDeliveryTimeout uses
	// the record timestamp, which can be old when forwarding to the DLQ.
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DialTimeout(timeout),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return client, nil
}

func PublishTraced(ctx context.Context, producer recordProducer, record *kgo.Record, tracer trace.Tracer) (err error) {
	if cause := ctx.Err(); cause != nil {
		return cause
	}
	ctx, span := tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), destination(record.Topic))
	defer func() {
		if err != nil {
			span.SetStatus(codes.Error, "Kafka publication failed")
		}
		span.End()
	}()
	headers := recordHeaders{record}
	if span.SpanContext().IsValid() {
		headers.delete("tracestate")
	}
	propagation.TraceContext{}.Inject(ctx, headers)
	return Publish(ctx, producer, record)
}

func Publish(ctx context.Context, producer recordProducer, record *kgo.Record) error {
	if cause := ctx.Err(); cause != nil {
		return cause
	}
	confirmed := make(chan error, 1)
	producer.TryProduce(ctx, record, func(_ *kgo.Record, err error) {
		confirmed <- err
	})
	select {
	case err := <-confirmed:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
