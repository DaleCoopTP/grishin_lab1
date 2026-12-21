package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestProcessBatchKeepsPartitionPrefixes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	publishErr := errors.New("DLQ unavailable")
	otherPartition := make(chan struct{})
	consumer := &Consumer{tracer: noop.NewTracerProvider().Tracer("test"), handle: func(ctx context.Context, record *kgo.Record) error {
		switch {
		case record.Partition == 1:
			close(otherPartition)
		case record.Offset == 10:
			select {
			case <-otherPartition:
			case <-ctx.Done():
				return ctx.Err()
			}
		case record.Offset == 11:
			return publishErr
		default:
			t.Error("processed a later record after the DLQ failure")
		}
		return nil
	}}
	records := []*kgo.Record{
		{Partition: 0, Offset: 10}, {Partition: 1, Offset: 30}, {Partition: 0, Offset: 11}, {Partition: 0, Offset: 12},
	}
	got, err := consumer.processBatch(ctx, ctx, records)
	if !errors.Is(err, publishErr) || len(got) != 2 {
		t.Fatalf("processed %v, error %v", got, err)
	}
	for _, record := range got {
		if record != records[0] && record != records[1] {
			t.Fatalf("unexpected partition prefix: %v", record)
		}
	}
}

func TestProcessPartitionDrainsCurrentRecordUponStop(t *testing.T) {
	workCtx := t.Context()
	pollCtx, stop := context.WithCancel(workCtx)
	defer stop()
	consumer := &Consumer{tracer: noop.NewTracerProvider().Tracer("test"), handle: func(ctx context.Context, record *kgo.Record) error {
		stop()
		if ctx.Err() != nil || record.Offset != 1 {
			t.Errorf("unexpected work after stopping poll: offset %d, context %v", record.Offset, ctx.Err())
		}
		return nil
	}}
	got := consumer.processPartition(pollCtx, workCtx, []*kgo.Record{{Offset: 1}, {Offset: 2}})
	if got.err != nil || got.last == nil || got.last.Offset != 1 {
		t.Fatalf("unexpected prefix during shutdown: %+v", got)
	}
}
