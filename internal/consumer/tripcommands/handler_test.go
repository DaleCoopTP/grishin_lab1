package tripcommands_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/grishin_lab1/internal/consumer/tripcommands"
	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/model"
)

const (
	commandTopic = "trip.commands.v1"
	dlqTopic     = "trip.commands.v1.dlq"
)

func TestHandleValidAndDuplicateCommand(t *testing.T) {
	ctx := t.Context()
	record, id, input := validCommand()
	create := NewMockcommandCreator(gomock.NewController(t))
	gomock.InOrder(
		create.EXPECT().CreateFromCommand(ctx, id, input).Return(false, nil),
		create.EXPECT().CreateFromCommand(ctx, id, input).Return(true, nil),
	)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	handler, err := tripcommands.New(create, func(context.Context, *kgo.Record) error {
		t.Error("valid command was sent to DLQ")
		return nil
	}, dlqTopic, time.Second, logger, noop.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := handler.Handle(ctx, record); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSendDLQPreservesRecordAndReturnsPublishFailure(t *testing.T) {
	publishErr := errors.New("DLQ unavailable")
	for _, tt := range []struct {
		name       string
		wantReason string
		createErr  error
		publishErr error
		alter      func(*kgo.Record)
	}{
		{name: "invalid JSON", wantReason: "invalid_json", alter: func(r *kgo.Record) { r.Value = []byte("{broken") }},
		{name: "missing coordinates", wantReason: "invalid_command", alter: func(r *kgo.Record) {
			r.Value = bytes.Replace(r.Value, []byte(`"latitude":0,`), nil, 1)
		}},
		{name: "wrong Kafka key", wantReason: "invalid_command", alter: func(r *kgo.Record) { r.Key = []byte(uuid.NewString()) }},
		{name: "busy driver", wantReason: "driver_busy", createErr: fmt.Errorf("create trip: %w", trip.ErrDriverBusy)},
		{name: "DLQ write failure", wantReason: "processing_error", createErr: errors.New("database unavailable"), publishErr: publishErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			record, id, input := validCommand()
			if tt.alter != nil {
				tt.alter(record)
			}
			create := NewMockcommandCreator(gomock.NewController(t))
			if tt.createErr != nil {
				create.EXPECT().CreateFromCommand(ctx, id, input).Return(false, tt.createErr)
			}
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			published := false
			handler, err := tripcommands.New(create, func(ctx context.Context, rejected *kgo.Record) error {
				published = true
				if _, ok := ctx.Deadline(); !ok {
					t.Error("DLQ write has no deadline")
				}
				assertDLQRecord(t, rejected, record, tt.wantReason)
				return tt.publishErr
			}, dlqTopic, time.Second, logger, noop.NewMeterProvider().Meter("test"))
			if err != nil {
				t.Fatal(err)
			}
			if err := handler.Handle(ctx, record); !published || !errors.Is(err, tt.publishErr) {
				t.Fatalf("published=%t, error %v, want %v", published, err, tt.publishErr)
			}
			if logged := strings.Contains(logs.String(), `"level":"ERROR"`); logged != (tt.publishErr == nil) {
				t.Fatalf("unexpected DLQ log %s", &logs)
			}
		})
	}
}

func assertDLQRecord(t *testing.T, got, original *kgo.Record, reason string) {
	t.Helper()
	if got.Topic != dlqTopic || !bytes.Equal(got.Key, original.Key) || !bytes.Equal(got.Value, original.Value) ||
		!got.Timestamp.Equal(original.Timestamp) || len(got.Headers) != 7 || len(original.Headers) != 1 {
		t.Fatalf("DLQ did not preserve the record: %+v", got)
	}
	headers := make(map[string]string, len(got.Headers))
	for _, header := range got.Headers {
		headers[header.Key] = string(header.Value)
	}
	occurredAt, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"])
	if err != nil || occurredAt.Location() != time.UTC || headers["dlq.reason"] != reason ||
		headers["dlq.error"] == "" || headers["dlq.original_topic"] != commandTopic ||
		headers["dlq.original_partition"] != "1" || headers["dlq.original_offset"] != "42" ||
		headers["content-type"] != "application/json" {
		t.Fatalf("unexpected DLQ headers: %v", headers)
	}
}

func validCommand() (*kgo.Record, uuid.UUID, model.CreateTripInput) {
	id := uuid.New()
	input := model.CreateTripInput{
		UserID: uuid.New(), DriverID: uuid.New(), EndPoint: trip.Point{Latitude: 30, Longitude: 40},
	}
	body := fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":30,"longitude":40},"price":0,"issued_at":"2026-04-02T10:00:00Z","future_field":true}`, id, input.UserID, input.DriverID)
	record := &kgo.Record{
		Topic: commandTopic, Partition: 1, Offset: 42, Timestamp: time.Now().UTC(),
		Key: []byte(input.DriverID.String()), Value: []byte(body),
		Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
	}
	return record, id, input
}
