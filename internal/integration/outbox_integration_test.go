//go:build integration

package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/outbox"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/postgres/transaction"
	outboxrepo "github.com/DaleCoopTP/grishin_lab1/internal/repository/outbox"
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
