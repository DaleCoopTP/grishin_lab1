package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/DaleCoopTP/grishin_lab1/internal/infra/retry"
)

func NewProducer(brokers []string, timeout time.Duration, policy retry.Policy) (*kgo.Client, error) {
	// Publish is bounded by the caller's context. RecordDeliveryTimeout uses
	// the record timestamp, which can be old when forwarding to the DLQ.
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DialTimeout(timeout),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Prefer application retries for confirmed failures. franz-go keeps
		// control of the sequence when the result of an idempotent write is unknown.
		kgo.RecordRetries(0),
		kgo.UnknownTopicRetries(0),
		kgo.RetryBackoffFn(func(failures int) time.Duration { return policy.Delay(failures - 1) }),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return client, nil
}

// Publisher retries failed confirmations within the deadline supplied by the
// caller. A record is never re-enqueued just because the caller stopped waiting.
type Publisher struct {
	producer recordProducer
	policy   retry.Policy
}

func NewPublisher(producer recordProducer, policy retry.Policy) *Publisher {
	return &Publisher{producer: producer, policy: policy}
}

func (p *Publisher) Publish(ctx context.Context, record *kgo.Record) error {
	return p.policy.Do(ctx, func(ctx context.Context) error {
		// franz-go writes delivery fields to the submitted record. Use a fresh
		// envelope on every attempt with identical key, payload, and headers.
		attempt := *record
		attempt.Headers = slices.Clone(record.Headers)
		return Publish(ctx, p.producer, &attempt)
	}, classifyPublish)
}

func classifyPublish(err error) retry.Decision {
	var brokerErr *kerr.Error
	if errors.As(err, &brokerErr) {
		return retry.Decision{Retry: brokerErr.Retriable && brokerErr != kerr.CorruptMessage}
	}
	var networkErr net.Error
	return retry.Decision{Retry: errors.Is(err, kgo.ErrMaxBuffered) ||
		errors.Is(err, kgo.ErrRecordRetries) || errors.Is(err, kgo.ErrRecordTimeout) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) ||
		(errors.As(err, &networkErr) && networkErr.Timeout())}
}

func PublishTraced(ctx context.Context, producer recordProducer, record *kgo.Record, tracer trace.Tracer) error {
	return publishTraced(ctx, record, tracer, func(ctx context.Context, record *kgo.Record) error {
		return Publish(ctx, producer, record)
	})
}

func publishTraced(ctx context.Context, record *kgo.Record, tracer trace.Tracer, publish func(context.Context, *kgo.Record) error) (err error) {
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
	return publish(ctx, record)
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
