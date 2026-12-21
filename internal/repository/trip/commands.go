package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

func (r *Repository) LockCommand(ctx context.Context, commandID uuid.UUID) error {
	return r.lockKey(ctx, "command", "trip-command:"+commandID.String())
}

func (r *Repository) CommandProcessed(ctx context.Context, commandID uuid.UUID) (bool, error) {
	const query = "SELECT EXISTS (SELECT 1 FROM processed_commands WHERE command_id = $1)"
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	var processed bool
	if err := r.tx.Executor(queryCtx).QueryRow(queryCtx, query, commandID).Scan(&processed); err != nil {
		return false, fmt.Errorf("check processed command (SQL %q): %w", query, err)
	}
	return processed, nil
}

func (r *Repository) InsertProcessedCommand(ctx context.Context, commandID, tripID uuid.UUID) error {
	const query = "INSERT INTO processed_commands (command_id, trip_id) VALUES ($1, $2)"
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	if _, err := r.tx.Executor(queryCtx).Exec(queryCtx, query, commandID, tripID); err != nil {
		return fmt.Errorf("insert processed command (SQL %q): %w", query, err)
	}
	return nil
}
