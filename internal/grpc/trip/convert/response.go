package convert

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
)

func Trip(value trip.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id:             value.ID.String(),
		UserId:         value.UserID.String(),
		DriverId:       value.DriverID.String(),
		StartPoint:     coordinates(value.StartPoint),
		EndPoint:       coordinates(value.EndPoint),
		Price:          value.Price,
		Status:         tripStatus(value.Status),
		StartedAt:      timestamp(value.StartedAt),
		FinishedAt:     optionalTimestamp(value.FinishedAt),
		LastPositionAt: optionalTimestamp(value.LastPositionAt),
	}
}

func Position(value trip.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          value.ID,
		TripId:      value.TripID.String(),
		Coordinates: coordinates(value.Point),
		RecordedAt:  timestamp(value.RecordedAt),
	}
}

func coordinates(value trip.Point) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: value.Latitude, Longitude: value.Longitude}
}

func tripStatus(value string) tripv1.TripStatus {
	switch value {
	case trip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

func timestamp(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value)
}

func optionalTimestamp(value *time.Time) *timestamppb.Timestamp {
	if value == nil {
		return nil
	}
	return timestamp(*value)
}
