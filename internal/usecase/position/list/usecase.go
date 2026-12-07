package list

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/model"
)

type Usecase struct {
	repo positionRepository
}

func New(repo positionRepository) *Usecase {
	return &Usecase{repo: repo}
}

func (u *Usecase) List(ctx context.Context, tripID uuid.UUID) ([]trip.Position, error) {
	return u.ListFiltered(ctx, tripID, model.PositionFilter{})
}

func (u *Usecase) ListFiltered(ctx context.Context, tripID uuid.UUID, filter model.PositionFilter) ([]trip.Position, error) {
	if filter.Limit < 0 {
		return nil, &trip.ValidationError{Field: "limit", Reason: "must not be negative"}
	}
	if filter.From != nil && filter.To != nil && filter.To.Before(*filter.From) {
		return nil, &trip.ValidationError{Field: "to", Reason: "must not be before from"}
	}
	if _, err := u.repo.Get(ctx, tripID); err != nil {
		return nil, fmt.Errorf("list positions: %w", err)
	}
	positions, err := u.repo.ListPositions(ctx, tripID, filter)
	if err != nil {
		return nil, fmt.Errorf("list positions: %w", err)
	}
	return positions, nil
}
