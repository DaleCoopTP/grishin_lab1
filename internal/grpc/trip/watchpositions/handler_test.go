package watchpositions_test

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/watchpositions"
	"github.com/DaleCoopTP/grishin_lab1/internal/positionstream"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type watchService struct {
	tripv1.UnimplementedTripServiceServer
	handler *watchpositions.Handler
}

func (s watchService) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	return s.handler.Watch(req, stream)
}

func newWatchClient(t *testing.T, handler *watchpositions.Handler, opts ...grpc.ServerOption) (tripv1.TripServiceClient, *grpc.Server) {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(opts...)
	tripv1.RegisterTripServiceServer(server, watchService{handler: handler})
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///trip-service",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return tripv1.NewTripServiceClient(conn), server
}

func activeTrip(_ context.Context, id uuid.UUID) (trip.Trip, error) {
	return trip.Trip{ID: id, Status: trip.StatusActive}, nil
}

func subscribe(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, id uuid.UUID) grpc.ServerStreamingClient[tripv1.Position] {
	t.Helper()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatal(err)
	}
	return stream
}

func TestWatchBroadcastsAndDrainsAtFinish(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	hub := positionstream.New(2)
	client, _ := newWatchClient(t, watchpositions.New(hub, time.Second, activeTrip))
	id := uuid.New()
	first, second := subscribe(t, ctx, client, id), subscribe(t, ctx, client, id)
	hub.Publish(trip.Position{ID: 1, TripID: id})
	hub.Publish(trip.Position{ID: 2, TripID: id})
	hub.Finish(id)
	for _, stream := range []grpc.ServerStreamingClient[tripv1.Position]{first, second} {
		for _, want := range []int64{1, 2} {
			value, err := stream.Recv()
			if err != nil || value.GetId() != want || value.GetTripId() != id.String() {
				t.Fatalf("Recv = (%v, %v), want position %d", value, err, want)
			}
		}
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("Recv after finish = %v, want EOF", err)
		}
	}
}

func TestWatchRegistersBeforeReadingTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	hub := positionstream.New(1)
	id := uuid.New()
	client, _ := newWatchClient(t, watchpositions.New(hub, time.Second, func(ctx context.Context, id uuid.UUID) (trip.Trip, error) {
		hub.Finish(id)
		return activeTrip(ctx, id)
	}))
	if _, err := subscribe(t, ctx, client, id).Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("finish during status read = %v, want EOF", err)
	}
}

func TestWatchExitsOnCancellationAndShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	hub := positionstream.New(1)
	client, server := newWatchClient(t, watchpositions.New(hub, time.Second, activeTrip))
	id := uuid.New()
	clientCtx, cancelClient := context.WithCancel(ctx)
	defer cancelClient()
	first := subscribe(t, clientCtx, client, id)
	cancelClient()
	if _, err := first.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("canceled subscription = %v", err)
	}
	second := subscribe(t, ctx, client, id)
	hub.Close()
	if _, err := second.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("shutdown subscription = %v", err)
	}
	drained := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(drained)
	}()
	await(t, ctx, drained)
}

func TestWatchClosesSlowClientAndReleasesBlockedSend(t *testing.T) {
	for _, finish := range []bool{false, true} {
		name := "buffer overflow"
		if finish {
			name = "finish drain timeout"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			hub := positionstream.New(1)
			started, released := make(chan struct{}), make(chan struct{})
			option := grpc.StreamInterceptor(func(service any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
				headers, _ := metadata.FromIncomingContext(stream.Context())
				if len(headers.Get("block-send")) != 0 {
					stream = blockedStream{ServerStream: stream, started: started, released: released}
				}
				return next(service, stream)
			})
			client, _ := newWatchClient(t, watchpositions.New(hub, 20*time.Millisecond, activeTrip), option)
			id := uuid.New()
			slow := subscribe(t, metadata.AppendToOutgoingContext(ctx, "block-send", "1"), client, id)
			fast := subscribe(t, ctx, client, id)
			hub.Publish(trip.Position{ID: 1, TripID: id})
			await(t, ctx, started)
			assertPosition(t, fast, 1)
			if finish {
				hub.Finish(id)
			} else {
				for _, seq := range []int64{2, 3} {
					hub.Publish(trip.Position{ID: seq, TripID: id})
					assertPosition(t, fast, seq)
				}
			}
			if _, err := slow.Recv(); status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("slow stream = %v, want ResourceExhausted", err)
			}
			await(t, ctx, released)
		})
	}
}

type blockedStream struct {
	grpc.ServerStream
	started  chan struct{}
	released chan struct{}
}

func (s blockedStream) SendMsg(any) error {
	close(s.started)
	<-s.Context().Done()
	close(s.released)
	return s.Context().Err()
}

func await(t *testing.T, ctx context.Context, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func assertPosition(t *testing.T, stream grpc.ServerStreamingClient[tripv1.Position], want int64) {
	t.Helper()
	value, err := stream.Recv()
	if err != nil || value.GetId() != want {
		t.Fatalf("Recv = (%v, %v), want position %d", value, err, want)
	}
}
