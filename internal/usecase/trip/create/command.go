package create

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	tripdomain "github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/model"
)

func (s *Usecase) CreateFromCommand(ctx context.Context, commandID uuid.UUID, input model.CreateTripInput) (duplicate bool, err error) {
	if commandID == uuid.Nil {
		return false, &tripdomain.ValidationError{Field: "command_id", Reason: "must not be zero"}
	}

	var created tripdomain.Trip
	if err := s.tx.Do(ctx, func(txCtx context.Context) error {
		if err := s.repo.LockCommand(txCtx, commandID); err != nil {
			return err
		}
		processed, err := s.repo.CommandProcessed(txCtx, commandID)
		if err != nil {
			return err
		}
		if processed {
			duplicate = true
			return nil
		}
		created, err = s.createInTx(txCtx, input)
		if err != nil {
			return err
		}
		return s.repo.InsertProcessedCommand(txCtx, commandID, created.ID)
	}); err != nil {
		return false, fmt.Errorf("create trip from command: %w", err)
	}
	if !duplicate && s.events != nil {
		s.events.Created(ctx, created.ID)
	}
	return duplicate, nil
}
