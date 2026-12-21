package trip

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/outbox"
)

const completedEventType = "trip.completed"

type tripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

// CompletionEvent creates the event stored alongside the completed trip.
func CompletionEvent(value Trip) (outbox.Event, error) {
	if value.FinishedAt == nil {
		return outbox.Event{}, errors.New("trip has no completion timestamp")
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return outbox.Event{}, fmt.Errorf("generate trip completion event ID: %w", err)
	}
	finishedAt := value.FinishedAt.UTC()
	payload, err := json.Marshal(tripCompletedEvent{
		EventID: id, EventType: completedEventType, TripID: value.ID, UserID: value.UserID, DriverID: value.DriverID,
		Price: value.Price, StartedAt: value.StartedAt.UTC(), FinishedAt: finishedAt, OccurredAt: finishedAt,
	})
	if err != nil {
		return outbox.Event{}, fmt.Errorf("encode trip completion event: %w", err)
	}
	return outbox.Event{ID: id, AggregateType: "trip", AggregateID: value.ID, Type: completedEventType, Payload: payload}, nil
}
