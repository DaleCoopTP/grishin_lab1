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
		return internalError{cause: err}
	}
}

type internalError struct {
	cause error
}

func (e internalError) Error() string { return "internal server error" }

func (e internalError) GRPCStatus() *status.Status { return status.New(codes.Internal, e.Error()) }

func (e internalError) Unwrap() error { return e.cause }
