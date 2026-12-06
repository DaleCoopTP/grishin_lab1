package trip_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/watchpositions"
	"github.com/DaleCoopTP/grishin_lab1/internal/model"
	"github.com/DaleCoopTP/grishin_lab1/internal/positionstream"
)

type usecaseMocks struct {
	creator   *MocktripCreator
	reader    *MocktripReader
	finisher  *MocktripFinisher
	positions *MockpositionWriter
	route     *MockpositionReader
}

func newTestClient(t *testing.T) (tripv1.TripServiceClient, usecaseMocks) {
	t.Helper()
	ctrl := gomock.NewController(t)
	mocks := usecaseMocks{
		creator: NewMocktripCreator(ctrl), reader: NewMocktripReader(ctrl),
		finisher: NewMocktripFinisher(ctrl), positions: NewMockpositionWriter(ctrl), route: NewMockpositionReader(ctrl),
	}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	watcher := watchpositions.New(positionstream.New(32), time.Second, mocks.reader.Get)
	tripv1.RegisterTripServiceServer(server, trip.New(mocks.creator, mocks.reader, mocks.finisher, mocks.positions, mocks.route, watcher))
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		if err := <-serveDone; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve gRPC: %v", err)
		}
	})

	conn, err := grpc.NewClient("passthrough:///trip-service",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close gRPC connection: %v", err)
		}
	})
	return tripv1.NewTripServiceClient(conn), mocks
}

func TestTripService(t *testing.T) {
	id, userID, driverID := uuid.New(), uuid.New(), uuid.New()
	started := time.Date(2026, time.April, 2, 13, 0, 0, 0, time.UTC)
	recorded := started.Add(time.Minute)
	finished := recorded.Add(time.Minute)
	start := domain.Point{Latitude: 59.94, Longitude: 30.31}
	end := domain.Point{Latitude: 59.93, Longitude: 30.36}
	const price int64 = 3_000_000_000

	active := domain.Trip{
		ID: id, UserID: userID, DriverID: driverID, StartPoint: start, EndPoint: end,
		Price: price, StartedAt: started, Status: domain.StatusActive,
	}
	completed := active
	completed.Status = domain.StatusCompleted
	completed.FinishedAt, completed.LastPositionAt = &finished, &recorded

	startProto := &tripv1.Coordinates{Latitude: start.Latitude, Longitude: start.Longitude}
	endProto := &tripv1.Coordinates{Latitude: end.Latitude, Longitude: end.Longitude}
	activeProto := &tripv1.Trip{
		Id: id.String(), UserId: userID.String(), DriverId: driverID.String(),
		StartPoint: startProto, EndPoint: endProto, Price: price, StartedAt: timestamppb.New(started),
		Status: tripv1.TripStatus_TRIP_STATUS_ACTIVE,
	}
	completedProto := proto.CloneOf(activeProto)
	completedProto.Status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	completedProto.FinishedAt = timestamppb.New(finished)
	completedProto.LastPositionAt = timestamppb.New(recorded)

	position := domain.Position{ID: 42, TripID: id, Point: end, RecordedAt: recorded}
	positionProto := &tripv1.Position{Id: 42, TripId: id.String(), Coordinates: endProto, RecordedAt: timestamppb.New(recorded)}
	cases := []struct {
		name   string
		invoke func(context.Context, tripv1.TripServiceClient) (proto.Message, error)
		expect func(usecaseMocks, error)
		want   proto.Message
	}{
		{
			name: "CreateTrip",
			invoke: func(ctx context.Context, client tripv1.TripServiceClient) (proto.Message, error) {
				return client.CreateTrip(ctx, &tripv1.CreateTripRequest{
					UserId: userID.String(), DriverId: driverID.String(), StartPoint: startProto, EndPoint: endProto, Price: price,
				})
			},
			expect: func(m usecaseMocks, err error) {
				m.creator.EXPECT().Create(gomock.Any(), model.CreateTripInput{
					UserID: userID, DriverID: driverID, StartPoint: start, EndPoint: end, Price: price,
				}).Return(active, err)
			},
			want: activeProto,
		},
		{
			name: "GetTrip",
			invoke: func(ctx context.Context, client tripv1.TripServiceClient) (proto.Message, error) {
				return client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
			},
			expect: func(m usecaseMocks, err error) { m.reader.EXPECT().Get(gomock.Any(), id).Return(completed, err) },
			want:   completedProto,
		},
		{
			name: "FinishTrip",
			invoke: func(ctx context.Context, client tripv1.TripServiceClient) (proto.Message, error) {
				return client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id.String()})
			},
			expect: func(m usecaseMocks, err error) { m.finisher.EXPECT().Finish(gomock.Any(), id).Return(completed, err) },
			want:   completedProto,
		},
		{
			name: "AddPosition",
			invoke: func(ctx context.Context, client tripv1.TripServiceClient) (proto.Message, error) {
				return client.AddPosition(ctx, &tripv1.AddPositionRequest{
					TripId: id.String(), Coordinates: endProto, RecordedAt: timestamppb.New(recorded),
				})
			},
			expect: func(m usecaseMocks, err error) {
				m.positions.EXPECT().Save(gomock.Any(), id, end, recorded).Return(position, err)
			},
			want: positionProto,
		},
		{
			name: "ListPositions",
			invoke: func(ctx context.Context, client tripv1.TripServiceClient) (proto.Message, error) {
				return client.ListPositions(ctx, &tripv1.ListPositionsRequest{
					TripId: id.String(), From: timestamppb.New(started), To: timestamppb.New(finished), Limit: 5,
				})
			},
			expect: func(m usecaseMocks, err error) {
				m.route.EXPECT().ListFiltered(gomock.Any(), id, model.PositionFilter{
					From: &started, To: &finished, Limit: 5,
				}).Return([]domain.Position{position}, err)
			},
			want: &tripv1.ListPositionsResponse{Positions: []*tripv1.Position{positionProto}},
		},
	}
	outcomes := []struct {
		code codes.Code
		err  error
	}{
		{codes.OK, nil},
		{codes.InvalidArgument, &domain.ValidationError{Field: "trip_id", Reason: "is invalid"}},
		{codes.NotFound, domain.ErrNotFound},
		{codes.FailedPrecondition, domain.ErrCompleted},
		{codes.AlreadyExists, domain.ErrDriverBusy},
		{codes.Internal, errors.New("storage details")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, outcome := range outcomes {
				t.Run(outcome.code.String(), func(t *testing.T) {
					client, mocks := newTestClient(t)
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					backendErr := outcome.err
					if backendErr != nil {
						backendErr = fmt.Errorf("usecase: %w", backendErr)
					}
					tc.expect(mocks, backendErr)

					got, err := tc.invoke(ctx, client)
					if status.Code(err) != outcome.code {
						t.Fatalf("status: got %v, want %s", err, outcome.code)
					}
					if outcome.code == codes.OK && !proto.Equal(got, tc.want) {
						t.Fatalf("response: got %v, want %v", got, tc.want)
					}
					if outcome.code == codes.Internal && status.Convert(err).Message() != "internal server error" {
						t.Fatalf("internal error exposed details: %v", err)
					}
				})
			}
		})
	}
}

func TestRejectsMalformedRequests(t *testing.T) {
	client, _ := newTestClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	id := uuid.NewString()
	coordinates := &tripv1.Coordinates{Latitude: 10, Longitude: 20}
	invalid := &timestamppb.Timestamp{Nanos: -1}

	tests := []struct {
		name string
		call func() error
	}{
		{"invalid user ID", func() error {
			_, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: "invalid"})
			return err
		}},
		{"missing start point", func() error {
			_, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: id, DriverId: id, EndPoint: coordinates})
			return err
		}},
		{"zero trip ID", func() error {
			_, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: uuid.Nil.String()})
			return err
		}},
		{"missing finish ID", func() error {
			_, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{})
			return err
		}},
		{"missing coordinates", func() error {
			_, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id, RecordedAt: timestamppb.Now()})
			return err
		}},
		{"missing recorded_at", func() error {
			_, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id, Coordinates: coordinates})
			return err
		}},
		{"invalid recorded_at", func() error {
			_, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id, Coordinates: coordinates, RecordedAt: invalid})
			return err
		}},
		{"invalid from", func() error {
			_, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id, From: invalid})
			return err
		}},
		{"invalid to", func() error {
			_, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id, To: invalid})
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("status: got %v, want INVALID_ARGUMENT", err)
			}
		})
	}
}

func TestListPositionsWithoutFilters(t *testing.T) {
	client, mocks := newTestClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	id := uuid.New()
	mocks.route.EXPECT().ListFiltered(gomock.Any(), id, model.PositionFilter{}).Return(nil, nil)
	got, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id.String()})
	if err != nil || len(got.GetPositions()) != 0 {
		t.Fatalf("ListPositions: got %v, %v, want an empty route", got, err)
	}
}
