package tripcommands

import (
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/model"
)

type createTripCommand struct {
	CommandID  uuid.UUID    `json:"command_id"`
	UserID     uuid.UUID    `json:"user_id"`
	DriverID   uuid.UUID    `json:"driver_id"`
	StartPoint *coordinates `json:"start_point"`
	EndPoint   *coordinates `json:"end_point"`
	Price      *int64       `json:"price"`
	IssuedAt   time.Time    `json:"issued_at"`
}

type coordinates struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func (c createTripCommand) tripInput(key []byte) (model.CreateTripInput, error) {
	switch {
	case c.CommandID == uuid.Nil || c.UserID == uuid.Nil || c.DriverID == uuid.Nil:
		return model.CreateTripInput{}, errors.New("command_id, user_id and driver_id must be non-zero UUIDs")
	case c.IssuedAt.IsZero():
		return model.CreateTripInput{}, errors.New("issued_at is required")
	case c.Price == nil:
		return model.CreateTripInput{}, errors.New("price is required")
	case !c.StartPoint.present() || !c.EndPoint.present():
		return model.CreateTripInput{}, errors.New("start_point and end_point must contain latitude and longitude")
	case string(key) != c.DriverID.String():
		return model.CreateTripInput{}, errors.New("message key must match driver_id")
	}
	return model.CreateTripInput{
		UserID: c.UserID, DriverID: c.DriverID, Price: *c.Price,
		StartPoint: trip.Point{Latitude: *c.StartPoint.Latitude, Longitude: *c.StartPoint.Longitude},
		EndPoint:   trip.Point{Latitude: *c.EndPoint.Latitude, Longitude: *c.EndPoint.Longitude},
	}, nil
}

func (p *coordinates) present() bool {
	return p != nil && p.Latitude != nil && p.Longitude != nil
}
