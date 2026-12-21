package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/domainerror"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/convert"
)

func Handle(ctx context.Context, req *tripv1.FinishTripRequest, finish func(context.Context, uuid.UUID) (trip.Trip, error)) (*tripv1.Trip, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, domainerror.Status(err)
	}
	value, err := finish(ctx, id)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	return convert.Trip(value), nil
}
