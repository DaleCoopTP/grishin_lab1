package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
)

func ObserveConsumerLag(meter metric.Meter, client *kgo.Client, group, topic string, timeout time.Duration) (metric.Registration, error) {
	gauge, err := meter.Int64ObservableGauge("tripgo.consumer.lag", metric.WithUnit("{message}"))
	if err != nil {
		return nil, fmt.Errorf("create consumer lag gauge: %w", err)
	}
	admin := kadm.NewClient(client)
	return meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		groups, err := admin.Lag(ctx, group)
		if err != nil {
			return nil
		}
		groupLag, ok := groups[group]
		if !ok || groupLag.Error() != nil || len(groupLag.Lag[topic]) == 0 {
			return nil
		}
		var total int64
		for _, partition := range groupLag.Lag[topic] {
			if partition.Err != nil || partition.Lag < 0 {
				return nil
			}
			total += partition.Lag
		}
		observer.ObserveInt64(gauge, total)
		return nil
	}, gauge)
}
