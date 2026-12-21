package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/outbox"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/postgres/transaction"
)

var ErrTransactionRequired = errors.New("outbox operation requires an active transaction")

type Repository struct {
	tx           *transaction.Manager
	queryTimeout time.Duration
}

func New(tx *transaction.Manager, queryTimeout time.Duration) *Repository {
	return &Repository{tx: tx, queryTimeout: queryTimeout}
}

// Insert adds an event in the caller's transaction. The caller must serialize
// writes for the aggregate, for example by locking the trip row.
func (r *Repository) Insert(ctx context.Context, event outbox.Event) error {
	const query = `
		INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, created_at)
		SELECT $1, $2, $3, $4, $5, GREATEST(clock_timestamp(), MAX(created_at) + INTERVAL '1 microsecond')
		FROM outbox_events
		WHERE aggregate_type = $2 AND aggregate_id = $3 AND published_at IS NULL`
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	tx, ok := r.tx.ActiveExecutor(ctx)
	if !ok {
		return ErrTransactionRequired
	}
	if _, err := tx.Exec(ctx, query, event.ID, event.AggregateType, event.AggregateID, event.Type, event.Payload); err != nil {
		return fmt.Errorf("insert outbox event (SQL %q): %w", query, err)
	}
	return nil
}

// LockReady locks up to limit events until the transaction ends. Only the
// oldest unpublished event of an aggregate can be claimed, even when it is
// delayed or locked by another publisher.
func (r *Repository) LockReady(ctx context.Context, limit int) ([]outbox.Event, error) {
	const query = `
		SELECT e.id, e.aggregate_type, e.aggregate_id, e.event_type, e.payload, e.created_at, e.attempts
		FROM outbox_events e
		WHERE e.published_at IS NULL AND e.next_attempt_at <= statement_timestamp()
		  AND NOT EXISTS (
			  SELECT 1 FROM outbox_events earlier
			  WHERE earlier.published_at IS NULL
			    AND earlier.aggregate_type = e.aggregate_type AND earlier.aggregate_id = e.aggregate_id
			    AND (earlier.created_at, earlier.id) < (e.created_at, e.id)
		  )
		ORDER BY e.next_attempt_at, e.created_at, e.id
		LIMIT $1
		FOR UPDATE OF e SKIP LOCKED`
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	tx, ok := r.tx.ActiveExecutor(ctx)
	if !ok {
		return nil, ErrTransactionRequired
	}
	rows, err := tx.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("lock ready outbox events (SQL %q): %w", query, err)
	}
	defer rows.Close()

	var events []outbox.Event
	for rows.Next() {
		var event outbox.Event
		if err := rows.Scan(&event.ID, &event.AggregateType, &event.AggregateID, &event.Type,
			&event.Payload, &event.CreatedAt, &event.Attempts); err != nil {
			return nil, fmt.Errorf("scan outbox event: %w", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read ready outbox events (SQL %q): %w", query, err)
	}
	return events, nil
}

func (r *Repository) MarkPublished(ctx context.Context, id uuid.UUID) error {
	const query = `UPDATE outbox_events SET published_at = clock_timestamp(), last_error = NULL
		WHERE id = $1 AND published_at IS NULL`
	return r.update(ctx, query, id)
}

func (r *Repository) Reschedule(ctx context.Context, id uuid.UUID, reason string, delay time.Duration) error {
	const query = `UPDATE outbox_events
		SET attempts = attempts + 1, last_error = $2,
		    next_attempt_at = clock_timestamp() + $3::bigint * INTERVAL '1 microsecond'
		WHERE id = $1 AND published_at IS NULL`
	return r.update(ctx, query, id, reason, delay.Microseconds())
}

func (r *Repository) update(ctx context.Context, query string, args ...any) error {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	tx, ok := r.tx.ActiveExecutor(ctx)
	if !ok {
		return ErrTransactionRequired
	}
	tag, err := tx.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("update outbox event (SQL %q): %w", query, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("update outbox event (SQL %q): expected one pending row, updated %d", query, tag.RowsAffected())
	}
	return nil
}

// Backlog includes delayed events as well as events ready for publication.
func (r *Repository) Backlog(ctx context.Context) (pending int64, oldestAgeSeconds float64, err error) {
	const query = `SELECT COUNT(*), GREATEST(0, EXTRACT(EPOCH FROM (statement_timestamp() - MIN(created_at))))::double precision
		FROM outbox_events WHERE published_at IS NULL`
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	if err := r.tx.Executor(ctx).QueryRow(ctx, query).Scan(&pending, &oldestAgeSeconds); err != nil {
		return 0, 0, fmt.Errorf("read outbox backlog (SQL %q): %w", query, err)
	}
	return pending, oldestAgeSeconds, nil
}
