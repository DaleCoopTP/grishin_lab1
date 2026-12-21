//go:build integration

package integration_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/outbox"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/postgres/transaction"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/retry"
	outboxrepo "github.com/DaleCoopTP/grishin_lab1/internal/repository/outbox"
	outboxworker "github.com/DaleCoopTP/grishin_lab1/internal/worker/outbox"
)

func testOutbox(t *testing.T) (*outboxrepo.Repository, *transaction.Manager, *pgxpool.Pool) {
	t.Helper()
	_, base := testUsecases(t)
	schema := pgx.Identifier{"outbox_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")}.Sanitize()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := base.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		if _, err := base.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg := base.Config()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema + ", public"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, "CREATE TABLE outbox_events (LIKE public.outbox_events INCLUDING ALL)"); err != nil {
		t.Fatal(err)
	}
	tx := transaction.NewTxManager(pool, 3*time.Second)
	return outboxrepo.New(tx, 3*time.Second), tx, pool
}

func outboxEvent(aggregateID uuid.UUID) outbox.Event {
	return outbox.Event{
		ID: uuid.New(), AggregateType: "trip", AggregateID: aggregateID,
		Type: "trip.completed", Payload: []byte(`{"test":true}`),
	}
}

func TestOutboxInsertRequiresTransactionAndRollsBack(t *testing.T) {
	repo, tx, _ := testOutbox(t)
	ctx := t.Context()
	event := outboxEvent(uuid.New())
	if err := repo.Insert(ctx, event); !errors.Is(err, outboxrepo.ErrTransactionRequired) {
		t.Fatalf("insert without transaction: %v", err)
	}
	if _, err := repo.LockReady(ctx, 10); !errors.Is(err, outboxrepo.ErrTransactionRequired) {
		t.Fatalf("lock without transaction: %v", err)
	}
	rollback := errors.New("force rollback")
	err := tx.Do(ctx, func(ctx context.Context) error {
		if err := repo.Insert(ctx, event); err != nil {
			return err
		}
		count, _, err := repo.Backlog(ctx)
		if count != 1 {
			t.Errorf("insertion not visible inside transaction: %d", count)
		}
		if err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("expected rollback: %v", err)
	}
	count, age, err := repo.Backlog(ctx)
	if err != nil || count != 0 || age != 0 {
		t.Fatalf("after rollback: pending %d, age %g, error %v", count, age, err)
	}
}

func TestOutboxLocksSkipConcurrentPublisherAndKeepAggregateOrder(t *testing.T) {
	repo, tx, pool := testOutbox(t)
	ctx := t.Context()
	tripID := uuid.New()
	first, next, other := outboxEvent(tripID), outboxEvent(tripID), outboxEvent(uuid.New())
	if err := tx.Do(ctx, func(ctx context.Context) error {
		for _, event := range []outbox.Event{first, next, other} {
			if err := repo.Insert(ctx, event); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := tx.Do(ctx, func(lockCtx context.Context) error {
		batch, err := repo.LockReady(lockCtx, 1)
		if err != nil {
			return err
		}
		assertOutboxBatch(t, batch, first.ID)
		// Start an independent database transaction while the first row is locked.
		if err := tx.Do(ctx, func(replicaCtx context.Context) error {
			batch, err := repo.LockReady(replicaCtx, 10)
			if err != nil {
				return err
			}
			assertOutboxBatch(t, batch, other.ID)
			return repo.MarkPublished(replicaCtx, other.ID)
		}); err != nil {
			return err
		}
		return repo.Reschedule(lockCtx, first.ID, "broker unavailable", time.Hour)
	}); err != nil {
		t.Fatal(err)
	}

	if err := tx.Do(ctx, func(ctx context.Context) error {
		batch, err := repo.LockReady(ctx, 10)
		assertOutboxBatch(t, batch)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	count, _, err := repo.Backlog(ctx)
	if err != nil || count != 2 {
		t.Fatalf("pending %d after retry deferral, error %v", count, err)
	}
	var attempts int
	var lastError string
	var delayed bool
	if err := pool.QueryRow(ctx, `SELECT attempts, last_error, next_attempt_at > statement_timestamp()
		FROM outbox_events WHERE id = $1`, first.ID).Scan(&attempts, &lastError, &delayed); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || lastError != "broker unavailable" || !delayed {
		t.Fatalf("unexpected retry state: attempts=%d, error=%q, delayed=%v", attempts, lastError, delayed)
	}
}

func assertOutboxBatch(t *testing.T, events []outbox.Event, want ...uuid.UUID) {
	t.Helper()
	if len(events) != len(want) {
		t.Fatalf("got %d locked events, want %d", len(events), len(want))
	}
	for i, id := range want {
		if events[i].ID != id {
			t.Fatalf("row %d: locked %s, want %s", i, events[i].ID, id)
		}
	}
}

func TestOutboxWorkerReschedulesAndPublishesAfterRecovery(t *testing.T) {
	repo, tx, pool := testOutbox(t)
	ctx := t.Context()
	event := outboxEvent(uuid.New())
	if err := tx.Do(ctx, func(ctx context.Context) error { return repo.Insert(ctx, event) }); err != nil {
		t.Fatal(err)
	}

	policy, err := retry.New(retry.Config{MaxAttempts: 3, Initial: time.Hour, Max: 2 * time.Hour, Multiplier: 2, Jitter: 0.2})
	if err != nil {
		t.Fatal(err)
	}
	var calls int
	w, err := outboxworker.New(outboxworker.Config{PollInterval: time.Second, BatchSize: 10, PublishTimeout: time.Second},
		tx, repo, func(_ context.Context, record outbox.Event) error {
			calls++
			if record.ID != event.ID || record.AggregateID != event.AggregateID {
				t.Errorf("unexpected published event: %+v", record)
			}
			if calls == 1 {
				return errors.New("broker unavailable")
			}
			return nil
		}, policy, noop.NewMeterProvider().Meter("test"), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}

	if err := w.PublishBatch(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.PublishBatch(ctx); err != nil {
		t.Fatal(err)
	}
	var pending, delayed bool
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT published_at IS NULL, next_attempt_at > statement_timestamp(), attempts
		FROM outbox_events WHERE id = $1`, event.ID).Scan(&pending, &delayed, &attempts); err != nil {
		t.Fatal(err)
	}
	if !pending || !delayed || attempts != 1 || calls != 1 {
		t.Fatalf("after broker failure: pending=%v, delayed=%v, attempts=%d, calls=%d", pending, delayed, attempts, calls)
	}

	// Move the persisted deadline to the current database time without sleeping.
	if _, err := pool.Exec(ctx, "UPDATE outbox_events SET next_attempt_at = statement_timestamp() WHERE id = $1", event.ID); err != nil {
		t.Fatal(err)
	}
	if err := w.PublishBatch(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.PublishBatch(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT published_at IS NULL FROM outbox_events WHERE id = $1", event.ID).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending || calls != 2 {
		t.Fatalf("after recovery: pending=%v, calls=%d", pending, calls)
	}
}

func TestOutboxWorkersPublishLockedRowOnlyOnce(t *testing.T) {
	repo, tx, pool := testOutbox(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	event := outboxEvent(uuid.New())
	if err := tx.Do(ctx, func(ctx context.Context) error { return repo.Insert(ctx, event) }); err != nil {
		t.Fatal(err)
	}
	policy, err := retry.New(retry.Config{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2, Jitter: 0.2})
	if err != nil {
		t.Fatal(err)
	}
	cfg := outboxworker.Config{PollInterval: time.Second, BatchSize: 10, PublishTimeout: time.Second}
	meter := noop.NewMeterProvider().Meter("test")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	firstStarted := make(chan struct{})
	confirm := make(chan struct{})
	first, err := outboxworker.New(cfg, tx, repo, func(ctx context.Context, value outbox.Event) error {
		if value.ID != event.ID {
			t.Errorf("published %s, want %s", value.ID, event.ID)
		}
		close(firstStarted)
		select {
		case <-confirm:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, policy, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	var secondCalls int
	second, err := outboxworker.New(cfg, tx, repo, func(context.Context, outbox.Event) error {
		secondCalls++
		return nil
	}, policy, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	firstResult := make(chan error, 1)
	go func() {
		defer close(firstResult)
		firstResult <- first.PublishBatch(ctx)
	}()
	defer func() {
		cancel()
		if err, ok := <-firstResult; ok && err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("first worker during cleanup: %v", err)
		}
	}()
	select {
	case <-firstStarted:
	case err := <-firstResult:
		t.Fatalf("first worker finished without publishing: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := second.PublishBatch(ctx); err != nil {
		t.Fatal(err)
	}
	close(confirm)
	if err := <-firstResult; err != nil {
		t.Fatal(err)
	}
	var published bool
	if err := pool.QueryRow(ctx, "SELECT published_at IS NOT NULL FROM outbox_events WHERE id = $1", event.ID).Scan(&published); err != nil {
		t.Fatal(err)
	}
	if !published || secondCalls != 0 {
		t.Fatalf("published=%v, calls from second worker=%d", published, secondCalls)
	}
}
