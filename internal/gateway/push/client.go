package push

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DaleCoopTP/grishin_lab1/internal/generated/push/v1"
)

type Client struct {
	conn     *grpc.ClientConn
	client   pushv1.PushServiceClient
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func New(address string, timeout time.Duration, tracer trace.Tracer, meter metric.Meter) (*Client, error) {
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create Push Service duration histogram: %w", err)
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, fmt.Errorf("create Push Service connection: %w", err)
	}
	return &Client{
		conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout, tracer: tracer, duration: duration,
	}, nil
}

func (c *Client) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	method := strings.TrimPrefix(pushv1.PushService_SendPush_FullMethodName, "/")
	methodAttr := attribute.String("rpc.method", method)
	ctx, span := c.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("rpc.system", "grpc"), methodAttr))
	defer span.End()

	start := time.Now()
	_, err := c.client.SendPush(withTraceMetadata(ctx), &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	code := status.Code(err)
	statusAttr := attribute.Int("rpc.grpc.status_code", int(code))
	c.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(methodAttr, statusAttr))
	span.SetAttributes(statusAttr)
	if err != nil {
		span.SetStatus(otelcodes.Error, code.String())
		return sendError{cause: err}
	}
	return nil
}

func (c *Client) Close() error { return c.conn.Close() }

func withTraceMetadata(ctx context.Context) context.Context {
	carrier := make(propagation.MapCarrier)
	propagation.TraceContext{}.Inject(ctx, carrier)
	if len(carrier) == 0 {
		return ctx
	}
	headers, _ := metadata.FromOutgoingContext(ctx)
	if headers == nil {
		headers = make(metadata.MD)
	}
	headers.Delete("tracestate")
	for key, value := range carrier {
		headers.Set(key, value)
	}
	return metadata.NewOutgoingContext(ctx, headers)
}

// The worker logs this error. Keep the gRPC code visible and leave the remote
// message in the underlying error.
type sendError struct {
	cause error
}

func (e sendError) Error() string { return "send push request: " + status.Code(e.cause).String() }

func (e sendError) Unwrap() error { return e.cause }
