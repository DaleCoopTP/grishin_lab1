package outbox

//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package outbox_test

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/outbox"
)

type txManager interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}

type repository interface {
	LockReady(ctx context.Context, limit int) ([]outbox.Event, error)
	MarkPublished(ctx context.Context, id uuid.UUID) error
	Reschedule(ctx context.Context, id uuid.UUID, reason string, delay time.Duration) error
	Backlog(ctx context.Context) (pending int64, oldestAgeSeconds float64, err error)
}
