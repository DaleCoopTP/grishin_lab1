package convert_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/convert"
)

func TestOptionalTimestamp(t *testing.T) {
	if got, err := convert.OptionalTimestamp("from", nil); err != nil || got != nil {
		t.Fatalf("missing timestamp: got %v, %v, want nil", got, err)
	}
	at := time.Time{}
	if got, err := convert.OptionalTimestamp("from", timestamppb.New(at)); err != nil || got == nil || !got.IsZero() {
		t.Fatalf("explicit zero time: got %v, %v, want a non-nil zero time", got, err)
	}
	if got, err := convert.Timestamp("recorded_at", &timestamppb.Timestamp{}); err != nil || !got.Equal(time.Unix(0, 0)) {
		t.Fatalf("zero protobuf timestamp: got %v, %v, want Unix epoch", got, err)
	}
}

func TestZeroDomainTimesAreOmitted(t *testing.T) {
	zero := time.Time{}
	value := convert.Trip(trip.Trip{LastPositionAt: &zero})
	if value.GetStartedAt() != nil || value.GetFinishedAt() != nil || value.GetLastPositionAt() != nil {
		t.Fatalf("expected no timestamps for zero domain times, got %v", value)
	}
	if value.GetStatus() != tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED {
		t.Fatalf("expected unspecified status, got %s", value.GetStatus())
	}
	if position := convert.Position(trip.Position{}); position.GetRecordedAt() != nil {
		t.Fatalf("expected no timestamp for a zero recorded_at, got %v", position)
	}
}
