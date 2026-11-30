package domainerror

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
)

func Status(err error) error {
	var validation *trip.ValidationError
	switch {
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, validation.Error())
	case errors.Is(err, trip.ErrNotFound):
		return status.Error(codes.NotFound, "trip not found")
	case errors.Is(err, trip.ErrCompleted):
		return status.Error(codes.FailedPrecondition, "trip completed")
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver already has an active trip")
	default:
		return status.Error(codes.Internal, "internal server error")
	}
}
