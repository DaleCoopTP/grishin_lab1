//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package kafka_test

package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

type recordProducer interface {
	TryProduce(ctx context.Context, record *kgo.Record, callback func(*kgo.Record, error))
}
