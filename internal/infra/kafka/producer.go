package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func NewProducer(brokers []string, timeout time.Duration) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DialTimeout(timeout),
		kgo.RecordDeliveryTimeout(max(timeout, time.Second)),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return client, nil
}

func Publish(ctx context.Context, producer recordProducer, record *kgo.Record) error {
	if err := ctx.Err(); err != nil {
		return err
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
