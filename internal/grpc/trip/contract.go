//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package trip_test

package trip

import (
	"context"
	"time"

	"github.com/google/uuid"

	tripdomain "github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/model"
)

type tripCreator interface {
	Create(ctx context.Context, input model.CreateTripInput) (tripdomain.Trip, error)
}

type tripReader interface {
	Get(ctx context.Context, id uuid.UUID) (tripdomain.Trip, error)
}

type tripFinisher interface {
	Finish(ctx context.Context, id uuid.UUID) (tripdomain.Trip, error)
}

type positionWriter interface {
	Save(ctx context.Context, tripID uuid.UUID, point tripdomain.Point, recordedAt time.Time) (tripdomain.Position, error)
}

type positionReader interface {
	ListFiltered(ctx context.Context, tripID uuid.UUID, filter model.PositionFilter) ([]tripdomain.Position, error)
}
