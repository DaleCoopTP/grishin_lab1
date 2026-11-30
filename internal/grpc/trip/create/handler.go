package create

import (
	"context"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/domainerror"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/convert"
	"github.com/DaleCoopTP/grishin_lab1/internal/model"
)

func Handle(ctx context.Context, req *tripv1.CreateTripRequest, create func(context.Context, model.CreateTripInput) (trip.Trip, error)) (*tripv1.Trip, error) {
	input, err := parseRequest(req)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	value, err := create(ctx, input)
	if err != nil {
		return nil, domainerror.Status(err)
	}
	return convert.Trip(value), nil
}

func parseRequest(req *tripv1.CreateTripRequest) (model.CreateTripInput, error) {
	userID, err := convert.UUID("user_id", req.GetUserId())
	if err != nil {
		return model.CreateTripInput{}, err
	}
	driverID, err := convert.UUID("driver_id", req.GetDriverId())
	if err != nil {
		return model.CreateTripInput{}, err
	}
	start, err := convert.Point("start_point", req.GetStartPoint())
	if err != nil {
		return model.CreateTripInput{}, err
	}
	end, err := convert.Point("end_point", req.GetEndPoint())
	if err != nil {
		return model.CreateTripInput{}, err
	}
	return model.CreateTripInput{
		UserID: userID, DriverID: driverID, StartPoint: start, EndPoint: end, Price: req.GetPrice(),
	}, nil
}
