package push

//go:generate go tool mockgen -destination retry_mock_test.go -package push github.com/DaleCoopTP/grishin_lab1/internal/generated/push/v1 PushServiceClient

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DaleCoopTP/grishin_lab1/internal/generated/push/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/circuitbreaker"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/ratelimit"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/retry"
)

func newRetryClient(t *testing.T, rpc pushv1.PushServiceClient, rps float64) *Client {
	t.Helper()
	meter := metricnoop.NewMeterProvider().Meter("test")
	logger := slog.New(slog.DiscardHandler)
	policy, err := retry.New(retry.Config{
		MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2, Jitter: 0.2,
	}, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	limiter, err := ratelimit.New(rps, 1, Operation, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	duration, err := meter.Float64Histogram("rpc.client.duration")
	if err != nil {
		t.Fatal(err)
	}
	breaker, err := circuitbreaker.New(t.Context(), circuitbreaker.Config{
		FailureThreshold: 5, OpenTimeout: time.Second, SuccessThreshold: 1,
	}, meter)
	if err != nil {
		t.Fatal(err)
	}
	return &Client{
		client: rpc, cfg: Config{RequestTimeout: 2 * time.Second, AttemptTimeout: 500 * time.Millisecond},
		policy: policy, limiter: limiter, breaker: breaker, tracer: tracenoop.NewTracerProvider().Tracer("test"), duration: duration,
	}
}

func TestRetryUsesOneTokenPerAttemptAndKeepsRequestID(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rpc := NewMockPushServiceClient(gomock.NewController(t))
				client := newRetryClient(t, rpc, 2)
				start := time.Now()
				var id string
				first := rpc.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, req *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
						id = req.GetRequestId()
						return nil, status.Error(code, "temporary")
					})
				second := rpc.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, req *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
						elapsed := time.Since(start)
						const refill = 500 * time.Millisecond
						if req.GetRequestId() != id || id == "" || elapsed < refill || elapsed > refill+time.Microsecond {
							t.Errorf("retry changed request identity or bypassed the limiter at %s", elapsed)
						}
						return &pushv1.SendPushResponse{}, nil
					})
				gomock.InOrder(first, second)
				if err := client.RequestPosition(t.Context(), uuid.New(), uuid.New()); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestPushRetriesAfterServerDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rpc := NewMockPushServiceClient(gomock.NewController(t))
		client := newRetryClient(t, rpc, 100)
		start := time.Now()
		first := rpc.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, _ *pushv1.SendPushRequest, opts ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
				for _, opt := range opts {
					if md, ok := opt.(grpc.TrailerCallOption); ok {
						*md.TrailerAddr = metadata.Pairs("retry-after", "1")
					}
				}
				return nil, status.Error(codes.ResourceExhausted, "limited")
			})
		second := rpc.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			DoAndReturn(func(context.Context, *pushv1.SendPushRequest, ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
				if elapsed := time.Since(start); elapsed != time.Second {
					t.Errorf("retry at %s, want 1s", elapsed)
				}
				return &pushv1.SendPushResponse{}, nil
			})
		gomock.InOrder(first, second)
		if err := client.RequestPosition(t.Context(), uuid.New(), uuid.New()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPushDoesNotRetryInvalidArgument(t *testing.T) {
	rpc := NewMockPushServiceClient(gomock.NewController(t))
	client := newRetryClient(t, rpc, 100)
	rpc.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, status.Error(codes.InvalidArgument, "invalid position request"))
	if err := client.RequestPosition(t.Context(), uuid.New(), uuid.New()); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got %v, want InvalidArgument", err)
	}
}

func TestPushRetriesAttemptTimeoutWithinTaskDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rpc := NewMockPushServiceClient(gomock.NewController(t))
		client := newRetryClient(t, rpc, 100)
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 750*time.Millisecond)
		defer cancel()
		rpc.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(2).
			DoAndReturn(func(ctx context.Context, _ *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
				before := time.Now()
				<-ctx.Done()
				if time.Since(before) > 500*time.Millisecond {
					t.Errorf("attempt exceeded its timeout")
				}
				return nil, status.FromContextError(ctx.Err()).Err()
			})
		err := client.RequestPosition(ctx, uuid.New(), uuid.New())
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 750*time.Millisecond {
			t.Fatalf("got %v at %s, want task deadline at 750ms", err, time.Since(start))
		}
	})
}

func TestPushStopsWaitingForTokenAtTaskDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rpc := NewMockPushServiceClient(gomock.NewController(t))
		client := newRetryClient(t, rpc, 1)
		client.cfg.RequestTimeout = 500 * time.Millisecond
		rpc.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, status.Error(codes.Unavailable, "temporary"))
		start := time.Now()
		err := client.RequestPosition(t.Context(), uuid.New(), uuid.New())
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 500*time.Millisecond {
			t.Fatalf("got %v at %s, want task deadline at 500ms", err, time.Since(start))
		}
	})
}

func TestOpenCircuitSkipsTokenWaitAndNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rpc := NewMockPushServiceClient(gomock.NewController(t))
		client := newRetryClient(t, rpc, 1)
		breaker, err := circuitbreaker.New(t.Context(), circuitbreaker.Config{
			FailureThreshold: 1, OpenTimeout: time.Second, SuccessThreshold: 1,
		}, metricnoop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		client.breaker = breaker
		rpc.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, status.Error(codes.Unavailable, "temporary"))
		started := time.Now()
		if err := client.RequestPosition(t.Context(), uuid.New(), uuid.New()); status.Code(err) != codes.Unavailable {
			t.Fatalf("opening call returned %v", err)
		}
		if err := client.RequestPosition(t.Context(), uuid.New(), uuid.New()); !errors.Is(err, circuitbreaker.ErrOpen) {
			t.Fatalf("open circuit returned %v", err)
		}
		if elapsed := time.Since(started); elapsed != 0 {
			t.Fatalf("open circuit consumed %s waiting on backoff or a token", elapsed)
		}

		<-time.After(time.Second)
		rpc.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(&pushv1.SendPushResponse{}, nil)
		if err := client.RequestPosition(t.Context(), uuid.New(), uuid.New()); err != nil || breaker.IsOpen() {
			t.Fatalf("recovery probe did not close the circuit: %v", err)
		}
	})
}

func TestOpenCircuitInterruptsAnotherWorkersBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rpc := NewMockPushServiceClient(gomock.NewController(t))
		client := newRetryClient(t, rpc, 100)
		breaker, err := circuitbreaker.New(t.Context(), circuitbreaker.Config{
			FailureThreshold: 2, OpenTimeout: time.Second, SuccessThreshold: 1,
		}, metricnoop.NewMeterProvider().Meter("test"))
		if err != nil {
			t.Fatal(err)
		}
		client.breaker = breaker
		rpc.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Return(nil, status.Error(codes.Unavailable, "temporary")).Times(2)
		first := make(chan error, 1)
		go func() { first <- client.RequestPosition(t.Context(), uuid.New(), uuid.New()) }()
		synctest.Wait()
		if breaker.IsOpen() {
			t.Fatal("circuit opened on the first failure")
		}
		<-time.After(15 * time.Millisecond)
		start := time.Now()
		if err := client.RequestPosition(t.Context(), uuid.New(), uuid.New()); status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
		if err := <-first; status.Code(err) != codes.Unavailable || !breaker.IsOpen() || time.Since(start) != 0 {
			t.Fatalf("backoff ended after %s with %v, open=%v", time.Since(start), err, breaker.IsOpen())
		}
	})
}
