package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/outbox"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/postgres/transaction"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/retry"
)

type Config struct {
	PollInterval   time.Duration
	BatchSize      int
	PublishTimeout time.Duration
}

type Worker struct {
	cfg     Config
	tx      transaction.TxManager
	repo    repository
	publish func(context.Context, outbox.Event) error
	policy  retry.Policy
	metrics measurements
	logger  *slog.Logger
}

func New(cfg Config, tx transaction.TxManager, repo repository, publish func(context.Context, outbox.Event) error,
	policy retry.Policy, meter metric.Meter, logger *slog.Logger,
) (*Worker, error) {
	if cfg.PollInterval <= 0 || cfg.BatchSize <= 0 || cfg.PublishTimeout <= 0 {
		return nil, fmt.Errorf("outbox poll interval, batch size and publish timeout must be positive")
	}
	metrics, err := newMeasurements(meter)
	if err != nil {
		return nil, err
	}
	return &Worker{cfg: cfg, tx: tx, repo: repo, publish: publish, policy: policy, metrics: metrics, logger: logger}, nil
}

// Start polls until stopped. The returned function cancels the active batch
// and waits for the worker within the shutdown context.
func (w *Worker) Start(parent context.Context) func(context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(w.cfg.PollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := w.PublishBatch(ctx); err != nil && ctx.Err() == nil {
					w.logger.WarnContext(ctx, "outbox poll failed", "error", err)
				}
			}
		}
	}()
	return func(ctx context.Context) error {
		cancel()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return fmt.Errorf("stop outbox worker: %w", ctx.Err())
		}
	}
}

// PublishBatch processes up to BatchSize events. Each row remains locked until
// its outcome is committed. A failed delivery is retried in a later poll.
func (w *Worker) PublishBatch(ctx context.Context) error {
	var counts batchCounts
	batchErr := w.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		counts, err = w.publishLocked(ctx)
		return err
	})
	if batchErr == nil {
		w.metrics.recordResults(ctx, counts)
	}
	if ctx.Err() != nil {
		return batchErr
	}
	pending, age, backlogErr := w.repo.Backlog(ctx)
	if backlogErr == nil {
		w.metrics.recordBacklog(ctx, pending, age)
	}
	return errors.Join(batchErr, backlogErr)
}

type batchCounts struct {
	ok, failed int64
}

func (w *Worker) publishLocked(ctx context.Context) (batchCounts, error) {
	var counts batchCounts
	events, err := w.repo.LockReady(ctx, w.cfg.BatchSize)
	if err != nil || len(events) == 0 {
		return counts, err
	}
	// The whole batch shares a Kafka budget. Keep half of the remaining
	// transaction time for recording results and committing PostgreSQL.
	budget := w.cfg.PublishTimeout
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline)/2)
	}
	publishCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	for _, event := range events {
		if publishCtx.Err() != nil {
			break
		}
		err := w.publish(publishCtx, event)
		if ctx.Err() != nil {
			return counts, ctx.Err()
		}
		if err == nil {
			if err := w.repo.MarkPublished(ctx, event.ID); err != nil {
				return counts, err
			}
			counts.ok++
			continue
		}
		delay := w.policy.Delay(event.Attempts)
		if err := w.repo.Reschedule(ctx, event.ID, err.Error(), delay); err != nil {
			return counts, err
		}
		counts.failed++
		w.logger.WarnContext(ctx, "outbox event publication failed",
			"event_id", event.ID, "event_type", event.Type, "next_attempt_in", delay.String(), "error", err)
	}
	return counts, ctx.Err()
}
