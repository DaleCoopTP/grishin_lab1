package listpositions

import (
	"context"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/domainerror"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/convert"
	"github.com/DaleCoopTP/grishin_lab1/internal/model"
)

func Handle(ctx context.Context, req *tripv1.ListPositionsRequest, list func(context.Context, uuid.UUID, model.PositionFilter) ([]trip.Position, error)) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, domainerror.Status(err)
	}
	from, err := convert.OptionalTimestamp("from", req.GetFrom())
	if err != nil {
		return nil, domainerror.Status(err)
	}
	to, err := convert.OptionalTimestamp("to", req.GetTo())
	if err != nil {
		return nil, domainerror.Status(err)
	}
	values, err := list(ctx, id, model.PositionFilter{From: from, To: to, Limit: int(req.GetLimit())})
	if err != nil {
		return nil, domainerror.Status(err)
	}
	positions := make([]*tripv1.Position, 0, len(values))
	for _, value := range values {
		positions = append(positions, convert.Position(value))
	}
	return &tripv1.ListPositionsResponse{Positions: positions}, nil
}
