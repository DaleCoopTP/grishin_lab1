package addposition

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/domainerror"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/convert"
)

func Handle(ctx context.Context, req *tripv1.AddPositionRequest, save func(context.Context, uuid.UUID, trip.Point, time.Time) (trip.Position, error)) (*tripv1.Position, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, domainerror.Status(err)
	}
	point, err := convert.Point("coordinates", req.GetCoordinates())
	if err != nil {
		return nil, domainerror.Status(err)
	}
	recordedAt, err := convert.Timestamp("recorded_at", req.GetRecordedAt())
	if err != nil {
		return nil, domainerror.Status(err)
	}
	value, err := save(ctx, id, point, recordedAt)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	return convert.Position(value), nil
}
