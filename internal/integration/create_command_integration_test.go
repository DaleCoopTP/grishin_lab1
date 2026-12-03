//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	tripdomain "github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/postgres/transaction"
	"github.com/DaleCoopTP/grishin_lab1/internal/model"
	triprepository "github.com/DaleCoopTP/grishin_lab1/internal/repository/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/usecase/trip/create"
)

func TestCreateFromCommandConcurrentDuplicates(t *testing.T) {
	usecases, pool := testUsecases(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	input, commandID := commandTripInput(), uuid.New()
	cleanupDriver(t, pool, input.DriverID)

	type result struct {
		duplicate bool
		err       error
	}
	const deliveries = 12
	start := make(chan struct{})
	results := make(chan result, deliveries)
	for range deliveries {
		go func() {
			<-start
			duplicate, err := usecases.create.CreateFromCommand(ctx, commandID, input)
			results <- result{duplicate, err}
		}()
	}
	close(start)
	duplicates := 0
	for range deliveries {
		got := <-results
		if got.err != nil {
			t.Errorf("delivery: %v", got.err)
		}
		if got.duplicate {
			duplicates++
		}
	}
	if duplicates != deliveries-1 {
		t.Fatalf("got %d duplicates, want %d", duplicates, deliveries-1)
	}

	var tripID uuid.UUID
	var trips, history int
	var processedAt time.Time
	const query = `
		SELECT trip_id, processed_at,
		    (SELECT count(*) FROM trips WHERE driver_id = $2),
		    (SELECT count(*) FROM trip_status_history WHERE trip_id = processed_commands.trip_id)
		FROM processed_commands WHERE command_id = $1`
	if err := pool.QueryRow(ctx, query, commandID, input.DriverID).Scan(&tripID, &processedAt, &trips, &history); err != nil {
		t.Fatal(err)
	}
	if tripID == uuid.Nil || processedAt.IsZero() || trips != 1 || history != 1 {
		t.Fatalf("processed command: trip %s, processed at %s, trips %d, history rows %d", tripID, processedAt, trips, history)
	}

	nextID := uuid.New()
	if duplicate, err := usecases.create.CreateFromCommand(ctx, nextID, input); duplicate || !errors.Is(err, tripdomain.ErrDriverBusy) {
		t.Fatalf("new command for busy driver = (%t, %v)", duplicate, err)
	}
	if _, err := usecases.finish.Finish(ctx, tripID); err != nil {
		t.Fatal(err)
	}
	if duplicate, err := usecases.create.CreateFromCommand(ctx, commandID, input); !duplicate || err != nil {
		t.Fatalf("duplicate after finish = (%t, %v)", duplicate, err)
	}
	if duplicate, err := usecases.create.CreateFromCommand(ctx, nextID, input); duplicate || err != nil {
		t.Fatalf("previously failed command with free driver = (%t, %v)", duplicate, err)
	}
}

func TestCreateFromCommandRollsBackWhenRecordFails(t *testing.T) {
	usecases, pool := testUsecases(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	input, commandID := commandTripInput(), uuid.New()
	cleanupDriver(t, pool, input.DriverID)

	tx := transaction.NewTxManager(pool, 5*time.Second)
	repo := triprepository.NewRepository(tx, 3*time.Second)
	usecase := create.New(invalidCommandReference{repo}, tx, nil)
	duplicate, err := usecase.CreateFromCommand(ctx, commandID, input)
	var pgErr *pgconn.PgError
	if duplicate || !errors.As(err, &pgErr) || pgErr.Code != "23503" || pgErr.ConstraintName != "processed_commands_trip_id_fkey" {
		t.Fatalf("CreateFromCommand = (%t, %v), want command foreign key error", duplicate, err)
	}

	const query = `
		SELECT EXISTS (SELECT 1 FROM trips WHERE driver_id = $1),
		       EXISTS (SELECT 1 FROM processed_commands WHERE command_id = $2)`
	var tripExists, commandExists bool
	if err := pool.QueryRow(ctx, query, input.DriverID, commandID).Scan(&tripExists, &commandExists); err != nil {
		t.Fatal(err)
	}
	if tripExists || commandExists {
		t.Fatalf("rollback left trip=%t, command=%t", tripExists, commandExists)
	}
	if duplicate, err := usecases.create.CreateFromCommand(ctx, commandID, input); duplicate || err != nil {
		t.Fatalf("retry after rollback = (%t, %v)", duplicate, err)
	}
}

type invalidCommandReference struct {
	*triprepository.Repository
}

func (r invalidCommandReference) InsertProcessedCommand(ctx context.Context, commandID, _ uuid.UUID) error {
	return r.Repository.InsertProcessedCommand(ctx, commandID, uuid.Nil)
}

func commandTripInput() model.CreateTripInput {
	return model.CreateTripInput{
		UserID: uuid.New(), DriverID: uuid.New(), Price: 100,
		StartPoint: tripdomain.Point{Latitude: 1, Longitude: 2},
		EndPoint:   tripdomain.Point{Latitude: 3, Longitude: 4},
	}
}
