//go:generate go tool mockgen -source contract.go -destination mocks_test.go -package tripcommands_test

package tripcommands

import (
	"context"

	"github.com/google/uuid"

	"github.com/DaleCoopTP/grishin_lab1/internal/model"
)

type commandCreator interface {
	CreateFromCommand(ctx context.Context, commandID uuid.UUID, input model.CreateTripInput) (bool, error)
}
