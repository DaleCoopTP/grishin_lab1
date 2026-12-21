package push_test

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DaleCoopTP/grishin_lab1/internal/gateway/push"
	"github.com/DaleCoopTP/grishin_lab1/internal/generated/push/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/circuitbreaker"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/ratelimit"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/retry"
)

const sendPushMethod = "tripgo.push.v1.PushService/SendPush"

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type pushServer struct {
	pushv1.UnimplementedPushServiceServer
	handler func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s pushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.handler(ctx, req)
}

type countingListener struct {
	net.Listener
	connections atomic.Int32
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.connections.Add(1)
	}
	return conn, err
}

type fixture struct {
	client   *push.Client
	listener *countingListener
	tracer   trace.Tracer
	spans    *tracetest.SpanRecorder
	reader   *sdkmetric.ManualReader
}

func newFixture(t *testing.T, timeout time.Duration, stub pushServer) fixture {
	t.Helper()
	raw, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := &countingListener{Listener: raw}
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, stub)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-served; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve Push Service: %v", err)
		}
	})

	spans := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("push-test")
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("push-test")
	policy, err := retry.New(retry.Config{
		MaxAttempts: 1, Initial: time.Millisecond, Max: time.Second, Multiplier: 2, Jitter: 0.2,
	}, noop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	limiter, err := ratelimit.New(20, 40, push.Operation, noop.NewMeterProvider().Meter("push-test"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	breaker, err := circuitbreaker.New(t.Context(), circuitbreaker.Config{
		FailureThreshold: 5, OpenTimeout: time.Second, SuccessThreshold: 1,
	}, noop.NewMeterProvider().Meter("push-test"))
	if err != nil {
		t.Fatal(err)
	}
	client, err := push.New(push.Config{
		Address: listener.Addr().String(), RequestTimeout: timeout, AttemptTimeout: timeout,
	}, policy, limiter, breaker, tracer, meter)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return fixture{client: client, listener: listener, tracer: tracer, spans: spans, reader: reader}
}

func TestRequestPositionUsesOneConnection(t *testing.T) {
	type request struct {
		message *pushv1.SendPushRequest
		headers metadata.MD
	}
	calls := make(chan request, 2)
	f := newFixture(t, time.Second, pushServer{handler: func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		headers, _ := metadata.FromIncomingContext(ctx)
		calls <- request{req, headers}
		return &pushv1.SendPushResponse{MessageId: "accepted"}, nil
	}})
	ctx, parent := f.tracer.Start(t.Context(), "position request")
	defer parent.End()
	driverID, tripID := uuid.New(), uuid.New()
	var previous string
	for range 2 {
		if err := f.client.RequestPosition(ctx, driverID, tripID); err != nil {
			t.Fatal(err)
		}
		call := <-calls
		req := call.message
		if req.GetRecipientId() != driverID.String() || req.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION ||
			len(req.GetData()) != 1 || req.GetData()["trip_id"] != tripID.String() {
			t.Fatalf("unexpected push request: %v", req)
		}
		if id, err := uuid.Parse(req.GetRequestId()); err != nil || id == uuid.Nil || req.GetRequestId() == previous {
			t.Fatalf("request ID = %q, previous = %q", req.GetRequestId(), previous)
		}
		previous = req.GetRequestId()
		spans := f.spans.Ended()
		outgoing := spans[len(spans)-1]
		want := "00-" + parent.SpanContext().TraceID().String() + "-" + outgoing.SpanContext().SpanID().String() + "-01"
		if headers := call.headers.Get("traceparent"); len(headers) != 1 || headers[0] != want || outgoing.SpanKind() != trace.SpanKindClient {
			t.Fatalf("outgoing trace: got %v, want %v", headers, want)
		}
	}
	if got := f.listener.connections.Load(); got != 1 {
		t.Fatalf("got %d connections for two requests, want 1", got)
	}
}

func TestRequestPositionRecordsStatusCode(t *testing.T) {
	const remoteMessage = "remote error details"
	for _, code := range []codes.Code{codes.OK, codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.InvalidArgument} {
		t.Run(code.String(), func(t *testing.T) {
			f := newFixture(t, time.Second, pushServer{handler: func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				if code == codes.OK {
					return &pushv1.SendPushResponse{}, nil
				}
				return nil, status.Error(code, remoteMessage)
			}})

			err := f.client.RequestPosition(t.Context(), uuid.New(), uuid.New())
			if status.Code(err) != code {
				t.Fatalf("got %v, want %s", err, code)
			}
			if err != nil && (!strings.Contains(err.Error(), code.String()) || strings.Contains(err.Error(), remoteMessage)) {
				t.Fatalf("worker log cannot safely distinguish gRPC status: %v", err)
			}

			var collected metricdata.ResourceMetrics
			if err := f.reader.Collect(t.Context(), &collected); err != nil {
				t.Fatal(err)
			}
			if len(collected.ScopeMetrics) != 1 || len(collected.ScopeMetrics[0].Metrics) != 1 {
				t.Fatalf("expected a single client metric, got %+v", collected)
			}
			rpcMetric := collected.ScopeMetrics[0].Metrics[0]
			histogram, ok := rpcMetric.Data.(metricdata.Histogram[float64])
			if rpcMetric.Name != "rpc.client.duration" || rpcMetric.Unit != "s" || !ok {
				t.Fatalf("unexpected metric: %+v", rpcMetric)
			}
			want := attribute.NewSet(attribute.String("rpc.method", sendPushMethod), attribute.Int("rpc.grpc.status_code", int(code)))
			if points := histogram.DataPoints; len(points) != 1 || points[0].Count != 1 || !points[0].Attributes.Equals(&want) {
				t.Fatalf("histogram points = %+v, want one call for %s", points, code)
			}
		})
	}
}

func TestRequestPositionAppliesCallTimeout(t *testing.T) {
	const timeout = 250 * time.Millisecond
	f := newFixture(t, timeout, pushServer{handler: func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	start := time.Now()
	err := f.client.RequestPosition(ctx, uuid.New(), uuid.New())
	if status.Code(err) != codes.DeadlineExceeded || ctx.Err() != nil {
		t.Fatalf("got %v at %s, parent error %v, want per-call deadline", err, time.Since(start), ctx.Err())
	}
}

func TestRequestPositionHonorsParentCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := newFixture(t, time.Second, pushServer{handler: func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	err := f.client.RequestPosition(ctx, uuid.New(), uuid.New())
	if status.Code(err) != codes.Canceled {
		t.Fatalf("got %v, want Canceled", err)
	}
}
