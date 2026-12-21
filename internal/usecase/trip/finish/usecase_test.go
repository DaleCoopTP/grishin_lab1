package finish_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/outbox"
	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/usecase/trip/finish"
)

func TestFinish(t *testing.T) {
	storageErr := errors.New("storage failure")
	commitErr := errors.New("commit failure")
	cases := []struct {
		name                                              string
		status                                            string
		getErr, saveErr, historyErr, outboxErr, commitErr error
		wantErr                                           error
	}{
		{name: "success", status: trip.StatusActive},
		{name: "already completed", status: trip.StatusCompleted, wantErr: trip.ErrCompleted},
		{name: "not found", getErr: trip.ErrNotFound, wantErr: trip.ErrNotFound},
		{name: "read failure", getErr: storageErr, wantErr: storageErr},
		{name: "save failure", status: trip.StatusActive, saveErr: storageErr, wantErr: storageErr},
		{name: "history failure", status: trip.StatusActive, historyErr: storageErr, wantErr: storageErr},
		{name: "outbox failure", status: trip.StatusActive, outboxErr: storageErr, wantErr: storageErr},
		{name: "commit failure", status: trip.StatusActive, commitErr: commitErr, wantErr: commitErr},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, tx := NewMocktripRepository(ctrl), NewMocktxManager(ctrl)
			events := NewMocktripEvents(ctrl)
			writer := NewMockoutboxWriter(ctrl)
			committed := false
			ctx := t.Context()
			txCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
				if err := fn(txCtx); err != nil {
					return err
				}
				committed = tc.commitErr == nil
				return tc.commitErr
			})
			id := uuid.New()
			initial := trip.Trip{
				ID: id, UserID: uuid.New(), DriverID: uuid.New(), Status: tc.status,
				Price: 1450, StartedAt: time.Date(2026, time.April, 2, 13, 0, 0, 0, time.UTC),
			}
			load := repo.EXPECT().GetForUpdate(txCtx, id).Return(initial, tc.getErr)
			var saved trip.Trip
			if tc.getErr == nil && tc.status == trip.StatusActive {
				save := repo.EXPECT().SaveCompletion(txCtx, gomock.Any()).After(load).
					DoAndReturn(func(_ context.Context, value trip.Trip) error {
						saved = value
						if saved.ID != id || saved.Status != trip.StatusCompleted || saved.FinishedAt == nil || saved.FinishedAt.IsZero() {
							t.Fatalf("unexpected saved completion: %+v", saved)
						}
						return tc.saveErr
					})
				if tc.saveErr == nil {
					history := repo.EXPECT().InsertHistory(txCtx, id, &initial.Status, trip.StatusCompleted, "Trip finished", gomock.Any()).After(save).
						DoAndReturn(func(_ context.Context, _ uuid.UUID, _ *string, _, _ string, at time.Time) error {
							if !at.Equal(*saved.FinishedAt) {
								t.Fatalf("history time %v differs from completion time %v", at, saved.FinishedAt)
							}
							return tc.historyErr
						})
					if tc.historyErr == nil {
						writer.EXPECT().Insert(txCtx, gomock.Any()).After(history).
							DoAndReturn(func(_ context.Context, event outbox.Event) error {
								assertCompletionEvent(t, event, saved)
								return tc.outboxErr
							})
					}
				}
			}
			if tc.wantErr == nil {
				events.EXPECT().Completed(ctx, gomock.Any()).Do(func(_ context.Context, value trip.Trip) {
					if !committed || value != saved {
						t.Fatalf("event before commit or with wrong trip: got %+v, want %+v", value, saved)
					}
				})
			}
			got, err := finish.New(repo, tx, writer, events).Finish(ctx, id)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Finish: got %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				saved = trip.Trip{}
			}
			if got != saved {
				t.Fatalf("Finish: got %+v, want %+v", got, saved)
			}
		})
	}
}

func assertCompletionEvent(t *testing.T, event outbox.Event, saved trip.Trip) {
	t.Helper()
	var payload struct {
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
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if event.ID == uuid.Nil || event.AggregateType != "trip" || event.AggregateID != saved.ID ||
		event.Type != "trip.completed" || payload.EventID != event.ID || payload.EventType != event.Type ||
		payload.TripID != saved.ID || payload.UserID != saved.UserID || payload.DriverID != saved.DriverID ||
		payload.Price != saved.Price || !payload.StartedAt.Equal(saved.StartedAt) ||
		!payload.FinishedAt.Equal(*saved.FinishedAt) || !payload.OccurredAt.Equal(*saved.FinishedAt) {
		t.Fatalf("unexpected completion event: %+v, payload: %+v", event, payload)
	}
}
