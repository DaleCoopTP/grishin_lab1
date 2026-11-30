package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
)

const tripCompletedType = "trip.completed"

type TripEvents struct {
	producer recordProducer
	topic    string
	timeout  time.Duration
	logger   *slog.Logger
	count    metric.Int64Counter
	duration metric.Float64Histogram
}

func NewTripEvents(producer recordProducer, topic string, timeout time.Duration, logger *slog.Logger, meter metric.Meter) (*TripEvents, error) {
	count, err := meter.Int64Counter("tripgo.events.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("create published events counter: %w", err)
	}
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create Kafka publish duration histogram: %w", err)
	}
	return &TripEvents{producer: producer, topic: topic, timeout: timeout, logger: logger, count: count, duration: duration}, nil
}

func (p *TripEvents) Completed(ctx context.Context, value trip.Trip) {
	record, err := completedRecord(p.topic, value)
	if err == nil {
		started := time.Now()
		err = p.publish(ctx, record)
		p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", p.topic)))
	}
	result := "ok"
	if err != nil {
		result = "error"
		p.logger.ErrorContext(ctx, "trip completion event publication failed",
			"trip_id", value.ID, "event_type", tripCompletedType, "topic", p.topic, "error", err)
	}
	p.count.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", tripCompletedType), attribute.String("result", result)))
}

func (p *TripEvents) publish(ctx context.Context, record *kgo.Record) error {
	// The trip is already committed. Give the broker a bounded attempt even if
	// the caller disconnects.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.timeout)
	defer cancel()
	confirmed := make(chan error, 1)
	p.producer.TryProduce(ctx, record, func(_ *kgo.Record, err error) {
		confirmed <- err
	})
	select {
	case err := <-confirmed:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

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

func completedRecord(topic string, value trip.Trip) (*kgo.Record, error) {
	if value.FinishedAt == nil {
		return nil, errors.New("trip has no completion timestamp")
	}
	id, err := uuid.NewRandom()
	if err != nil {
		return nil, fmt.Errorf("generate trip completion event ID: %w", err)
	}
	event := tripCompletedEvent{
		EventID: id, EventType: tripCompletedType, TripID: value.ID, UserID: value.UserID, DriverID: value.DriverID,
		Price: value.Price, StartedAt: value.StartedAt.UTC(), FinishedAt: value.FinishedAt.UTC(), OccurredAt: time.Now().UTC(),
	}
	body, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("encode trip completion event: %w", err)
	}
	return &kgo.Record{
		Topic: topic,
		Key:   []byte(value.ID.String()),
		Value: body,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "event_id", Value: []byte(event.EventID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
		Timestamp: event.OccurredAt,
	}, nil
}
