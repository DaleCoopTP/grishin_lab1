package create_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/usecase/trip/create"
)

func TestCreateFromCommand(t *testing.T) {
	recordErr := errors.New("record command failed")
	commitErr := errors.New("commit failed")
	for _, tt := range []struct {
		name                 string
		duplicate            bool
		recordErr, commitErr error
	}{
		{name: "new command"},
		{name: "duplicate", duplicate: true},
		{name: "record error", recordErr: recordErr},
		{name: "commit error", commitErr: commitErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo, tx, events := NewMocktripRepository(ctrl), NewMocktxManager(ctrl), NewMocktripEvents(ctrl)
			ctx := t.Context()
			txCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			input, commandID := validInput(), uuid.New()
			committed := false
			tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error {
				if err := fn(txCtx); err != nil {
					return err
				}
				committed = tt.commitErr == nil
				return tt.commitErr
			})

			lock := repo.EXPECT().LockCommand(txCtx, commandID).Return(nil)
			lookup := repo.EXPECT().CommandProcessed(txCtx, commandID).After(lock).Return(tt.duplicate, nil)
			var tripID uuid.UUID
			if !tt.duplicate {
				insert := repo.EXPECT().Insert(txCtx, gomock.Any()).After(lookup).Do(func(_ context.Context, value trip.Trip) {
					tripID = value.ID
				}).Return(nil)
				history := repo.EXPECT().InsertHistory(txCtx, gomock.Any(), (*string)(nil), trip.StatusActive, "Trip created", gomock.Any()).
					After(insert).Return(nil)
				repo.EXPECT().InsertProcessedCommand(txCtx, commandID, gomock.Any()).After(history).
					Do(func(_ context.Context, _, recordedID uuid.UUID) {
						if tripID == uuid.Nil || recordedID != tripID {
							t.Fatalf("recorded trip ID %s, want %s", recordedID, tripID)
						}
					}).Return(tt.recordErr)
				if tt.recordErr == nil && tt.commitErr == nil {
					events.EXPECT().Created(ctx, gomock.Any()).Do(func(_ context.Context, id uuid.UUID) {
						if !committed || id != tripID {
							t.Fatalf("created notification before commit or with wrong ID: %s", id)
						}
					})
				}
			}

			duplicate, err := create.New(repo, tx, events).CreateFromCommand(ctx, commandID, input)
			wantErr := tt.recordErr
			if wantErr == nil {
				wantErr = tt.commitErr
			}
			if duplicate != tt.duplicate || !errors.Is(err, wantErr) {
				t.Fatalf("CreateFromCommand = (%t, %v), want (%t, %v)", duplicate, err, tt.duplicate, wantErr)
			}
		})
	}
}

func TestCreateFromCommandRejectsZeroCommandID(t *testing.T) {
	ctrl := gomock.NewController(t)
	usecase := create.New(NewMocktripRepository(ctrl), NewMocktxManager(ctrl), nil)
	duplicate, err := usecase.CreateFromCommand(t.Context(), uuid.Nil, validInput())
	var validationErr *trip.ValidationError
	if duplicate || !errors.As(err, &validationErr) || validationErr.Field != "command_id" {
		t.Fatalf("CreateFromCommand = (%t, %v), want command_id validation error", duplicate, err)
	}
}
