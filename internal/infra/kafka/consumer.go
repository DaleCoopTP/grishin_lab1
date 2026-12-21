package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type ConsumerConfig struct {
	Brokers        []string
	Topic          string
	Group          string
	Workers        int
	RequestTimeout time.Duration
	ReconnectDelay time.Duration
}

type Consumer struct {
	cfg    ConsumerConfig
	handle func(context.Context, *kgo.Record) error
	logger *slog.Logger
	tracer trace.Tracer
}

func NewConsumer(cfg ConsumerConfig, handle func(context.Context, *kgo.Record) error, logger *slog.Logger, tracer trace.Tracer) *Consumer {
	return &Consumer{cfg: cfg, handle: handle, logger: logger, tracer: tracer}
}

// Start returns a stop function that stops polling immediately and lets
// in-flight records finish within the shutdown context's budget.
func (c *Consumer) Start(ctx context.Context) func(context.Context) error {
	pollCtx, stopPolling := context.WithCancel(ctx)
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancelWork()
		defer stopPolling()
		c.logger.InfoContext(workCtx, "Kafka command consumer started")
		defer c.logger.InfoContext(workCtx, "Kafka command consumer stopped")
		c.run(pollCtx, workCtx)
	}()
	return func(ctx context.Context) error {
		stopPolling()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			cancelWork()
			return fmt.Errorf("stop Kafka command consumer: %w", ctx.Err())
		}
	}
}

func (c *Consumer) run(pollCtx, workCtx context.Context) {
	for pollCtx.Err() == nil {
		if err := c.consumeSession(pollCtx, workCtx); err != nil {
			c.logger.ErrorContext(workCtx, "Kafka command consumer session failed", "group", c.cfg.Group, "error", err)
		}
		timer := time.NewTimer(c.cfg.ReconnectDelay)
		select {
		case <-pollCtx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (c *Consumer) consumeSession(pollCtx, workCtx context.Context) error {
	client, err := kgo.NewClient(
		kgo.WithContext(workCtx),
		kgo.SeedBrokers(c.cfg.Brokers...),
		kgo.DialTimeout(c.cfg.RequestTimeout),
		kgo.ConsumerGroup(c.cfg.Group),
		kgo.ConsumeTopics(c.cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return fmt.Errorf("create Kafka command consumer: %w", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(workCtx, c.cfg.RequestTimeout)
		defer cancel()
		_ = client.LeaveGroupContext(ctx)
		client.Close()
	}()

	for pollCtx.Err() == nil {
		fetches := client.PollRecords(pollCtx, c.cfg.Workers)
		processed, processErr := c.processBatch(pollCtx, workCtx, fetches.Records())
		commitErr := c.commit(workCtx, client, processed)
		client.AllowRebalance()
		if pollCtx.Err() != nil {
			return errors.Join(processErr, commitErr)
		}
		if err := errors.Join(processErr, commitErr, fetches.Err()); err != nil {
			// A new group session resumes from the broker's committed offsets.
			return err
		}
	}
	return nil
}

func (c *Consumer) commit(ctx context.Context, client *kgo.Client, processed []*kgo.Record) error {
	if len(processed) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	defer cancel()
	if err := client.CommitRecords(ctx, processed...); err != nil {
		return fmt.Errorf("commit command offsets: %w", err)
	}
	return nil
}

type partitionResult struct {
	last *kgo.Record
	err  error
}

func (c *Consumer) processBatch(pollCtx, workCtx context.Context, records []*kgo.Record) ([]*kgo.Record, error) {
	// PollRecords bounds the batch size and the number of partition workers.
	partitions := make(map[int32][]*kgo.Record)
	for _, record := range records {
		partitions[record.Partition] = append(partitions[record.Partition], record)
	}
	results := make(chan partitionResult, len(partitions))
	for _, partition := range partitions {
		go func() { results <- c.processPartition(pollCtx, workCtx, partition) }()
	}
	processed := make([]*kgo.Record, 0, len(partitions))
	var err error
	for range partitions {
		result := <-results
		if result.last != nil {
			processed = append(processed, result.last)
		}
		err = errors.Join(err, result.err)
	}
	return processed, err
}

func (c *Consumer) processPartition(pollCtx, workCtx context.Context, records []*kgo.Record) partitionResult {
	var result partitionResult
	for _, record := range records {
		if pollCtx.Err() != nil {
			break
		}
		if err := c.processRecord(workCtx, record); err != nil {
			result.err = fmt.Errorf("handle partition %d offset %d: %w", record.Partition, record.Offset, err)
			break
		}
		result.last = record
	}
	return result
}

func (c *Consumer) processRecord(ctx context.Context, record *kgo.Record) error {
	ctx = propagation.TraceContext{}.Extract(ctx, recordHeaders{record})
	ctx, span := c.tracer.Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer), destination(record.Topic))
	defer span.End()
	if err := c.handle(ctx, record); err != nil {
		span.SetStatus(codes.Error, "command processing failed")
		return err
	}
	return nil
}
