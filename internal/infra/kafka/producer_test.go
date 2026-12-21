package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/grishin_lab1/internal/infra/kafka"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/retry"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func testPublishPolicy(t *testing.T) retry.Policy {
	t.Helper()
	policy, err := retry.New(retry.Config{
		MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: 0.2,
	}, noop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func TestPublisherRetriesTemporaryConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := NewMockrecordProducer(gomock.NewController(t))
		publisher := kafka.NewPublisher(producer, testPublishPolicy(t))
		record := &kgo.Record{
			Topic: eventsTopic, Key: []byte("trip-id"), Value: []byte("event"),
			Headers: []kgo.RecordHeader{{Key: "event_id", Value: []byte("event-id")}},
		}
		start := time.Now()
		var firstRecord *kgo.Record
		first := producer.EXPECT().TryProduce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, attempt *kgo.Record, confirm func(*kgo.Record, error)) {
				firstRecord = attempt
				attempt.Offset = 999
				attempt.Headers[0].Key = "changed"
				confirm(attempt, fmt.Errorf("produce: %w", kerr.LeaderNotAvailable))
			})
		second := producer.EXPECT().TryProduce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, attempt *kgo.Record, confirm func(*kgo.Record, error)) {
				if attempt == firstRecord || attempt == record || attempt.Offset != 0 ||
					string(attempt.Key) != "trip-id" || string(attempt.Value) != "event" ||
					attempt.Headers[0].Key != "event_id" || string(attempt.Headers[0].Value) != "event-id" {
					t.Errorf("retry reused delivery fields or changed the record: %+v", attempt)
				}
				if got := time.Since(start); got < 80*time.Millisecond || got > 120*time.Millisecond {
					t.Errorf("first retry at %s, want 80–120ms", got)
				}
				confirm(attempt, nil)
			})
		gomock.InOrder(first, second)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := publisher.Publish(ctx, record); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPublisherReturnsPermanentErrorWithoutRetry(t *testing.T) {
	producer := NewMockrecordProducer(gomock.NewController(t))
	publisher := kafka.NewPublisher(producer, testPublishPolicy(t))
	producer.EXPECT().TryProduce(gomock.Any(), gomock.Any(), gomock.Any()).
		Do(func(_ context.Context, attempt *kgo.Record, confirm func(*kgo.Record, error)) {
			confirm(attempt, kerr.TopicAuthorizationFailed)
		})
	if err := publisher.Publish(t.Context(), &kgo.Record{Topic: eventsTopic}); !errors.Is(err, kerr.TopicAuthorizationFailed) {
		t.Fatalf("got %v, want broker authorization error", err)
	}
}

func TestPublisherStopsAtDeadlineDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := NewMockrecordProducer(gomock.NewController(t))
		publisher := kafka.NewPublisher(producer, testPublishPolicy(t))
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		producer.EXPECT().TryProduce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, attempt *kgo.Record, confirm func(*kgo.Record, error)) {
				confirm(attempt, kerr.NotLeaderForPartition)
			})
		if err := publisher.Publish(ctx, &kgo.Record{Topic: eventsTopic}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want deadline", err)
		}
	})
}

func TestPublisherDoesNotReenqueueWhenAcknowledgementArrivesLate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		producer := NewMockrecordProducer(gomock.NewController(t))
		publisher := kafka.NewPublisher(producer, testPublishPolicy(t))
		var ack func(*kgo.Record, error)
		producer.EXPECT().TryProduce(gomock.Any(), gomock.Any(), gomock.Any()).
			Do(func(_ context.Context, _ *kgo.Record, callback func(*kgo.Record, error)) { ack = callback })
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		if err := publisher.Publish(ctx, &kgo.Record{Topic: eventsTopic}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want deadline", err)
		}
		done := make(chan struct{})
		go func() {
			ack(nil, nil)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("late acknowledgement blocked the producer callback")
		}
	})
}
