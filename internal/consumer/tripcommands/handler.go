package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
)

type Handler struct {
	create   commandCreator
	publish  func(context.Context, *kgo.Record) error
	topic    string
	timeout  time.Duration
	logger   *slog.Logger
	count    metric.Int64Counter
	duration metric.Float64Histogram
}

func New(create commandCreator, publish func(context.Context, *kgo.Record) error, dlqTopic string, timeout time.Duration, logger *slog.Logger, meter metric.Meter) (*Handler, error) {
	count, err := meter.Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	if err != nil {
		return nil, fmt.Errorf("create commands consumed counter: %w", err)
	}
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create DLQ duration histogram: %w", err)
	}
	return &Handler{create: create, publish: publish, topic: dlqTopic, timeout: timeout, logger: logger, count: count, duration: duration}, nil
}

func (h *Handler) Handle(ctx context.Context, record *kgo.Record) error {
	var cmd createTripCommand
	if err := json.Unmarshal(record.Value, &cmd); err != nil {
		return h.sendDLQ(ctx, record, "invalid_json", err)
	}
	input, err := cmd.tripInput(record.Key)
	if err != nil {
		return h.sendDLQ(ctx, record, "invalid_command", err)
	}
	duplicate, err := h.create.CreateFromCommand(ctx, cmd.CommandID, input)
	if err != nil {
		var validation *trip.ValidationError
		switch {
		case errors.As(err, &validation):
			return h.sendDLQ(ctx, record, "invalid_command", err)
		case errors.Is(err, trip.ErrDriverBusy):
			return h.sendDLQ(ctx, record, "driver_busy", trip.ErrDriverBusy)
		default:
			return h.sendDLQ(ctx, record, "processing_error", err)
		}
	}
	result := "ok"
	if duplicate {
		result = "duplicate"
	}
	h.count.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	return nil
}

func (h *Handler) sendDLQ(ctx context.Context, record *kgo.Record, reason string, cause error) error {
	headers := append(slices.Clone(record.Headers),
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(record.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: strconv.AppendInt(nil, int64(record.Partition), 10)},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: strconv.AppendInt(nil, record.Offset, 10)},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	)
	publishCtx, cancel := context.WithTimeout(ctx, h.timeout)
	defer cancel()
	started := time.Now()
	err := h.publish(publishCtx, &kgo.Record{Topic: h.topic, Key: record.Key, Value: record.Value, Headers: headers, Timestamp: record.Timestamp})
	h.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", h.topic)))
	if err != nil {
		return fmt.Errorf("publish command to DLQ (%s): %w", reason, err)
	}
	h.logger.ErrorContext(ctx, "trip command sent to DLQ", "reason", reason,
		"topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
	h.count.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "dlq")))
	return nil
}
