package push

import (
	"context"
	"errors"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DaleCoopTP/grishin_lab1/internal/generated/push/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/circuitbreaker"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/ratelimit"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/retry"
)

const Operation = "push.send"

type Config struct {
	Address        string
	RequestTimeout time.Duration
	AttemptTimeout time.Duration
}

type Client struct {
	conn     *grpc.ClientConn
	client   pushv1.PushServiceClient
	cfg      Config
	policy   retry.Policy
	limiter  *ratelimit.Bucket
	breaker  *circuitbreaker.Breaker
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func New(cfg Config, policy retry.Policy, limiter *ratelimit.Bucket, breaker *circuitbreaker.Breaker, tracer trace.Tracer, meter metric.Meter) (*Client, error) {
	duration, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create Push Service duration histogram: %w", err)
	}
	conn, err := grpc.NewClient(cfg.Address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return nil, fmt.Errorf("create Push Service connection: %w", err)
	}
	return &Client{
		conn: conn, client: pushv1.NewPushServiceClient(conn), cfg: cfg, policy: policy,
		limiter: limiter, breaker: breaker, tracer: tracer, duration: duration,
	}, nil
}

func (c *Client) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	defer cancel()
	req := &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	}
	err := c.policy.Do(ctx, Operation, func(ctx context.Context) error {
		return c.breaker.Do(ctx, func(ctx context.Context) (circuitbreaker.Outcome, error) {
			return c.attempt(ctx, req)
		})
	}, func(err error) retry.Decision {
		decision := classify(err)
		decision.Stop = c.breaker.Opened()
		return decision
	})
	if errors.Is(err, circuitbreaker.ErrOpen) || errors.Is(err, circuitbreaker.ErrProbeLimit) {
		return err
	}
	if err != nil {
		return sendError{cause: err}
	}
	return nil
}

func (c *Client) attempt(ctx context.Context, req *pushv1.SendPushRequest) (circuitbreaker.Outcome, error) {
	if err := c.limiter.Wait(ctx); err != nil {
		return circuitbreaker.Ignored, err
	}
	if err := ctx.Err(); err != nil {
		return circuitbreaker.Ignored, err
	}
	err := c.send(ctx, req)
	switch status.Code(err) {
	case codes.OK:
		return circuitbreaker.Success, nil
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Internal:
		if ctx.Err() != context.Canceled {
			return circuitbreaker.Failure, err
		}
	}
	return circuitbreaker.Ignored, err
}

func (c *Client) send(ctx context.Context, req *pushv1.SendPushRequest) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
	defer cancel()
	method := strings.TrimPrefix(pushv1.PushService_SendPush_FullMethodName, "/")
	methodAttr := attribute.String("rpc.method", method)
	ctx, span := c.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("rpc.system", "grpc"), methodAttr))
	defer span.End()

	start := time.Now()
	var header, trailer metadata.MD
	_, err := c.client.SendPush(withTraceMetadata(ctx), req, grpc.Header(&header), grpc.Trailer(&trailer))
	code := status.Code(err)
	statusAttr := attribute.Int("rpc.grpc.status_code", int(code))
	c.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(methodAttr, statusAttr))
	span.SetAttributes(statusAttr)
	if err != nil {
		span.SetStatus(otelcodes.Error, code.String())
		if code == codes.ResourceExhausted {
			if delay := retryAfter(header, trailer); delay != nil {
				return sendError{cause: err, retryAfter: delay}
			}
		}
	}
	return err
}

func retryAfter(headers ...metadata.MD) *time.Duration {
	now := time.Now()
	for _, values := range headers {
		for _, value := range values.Get("retry-after") {
			if delay := retry.ParseRetryAfter(value, now); delay != nil {
				return delay
			}
		}
	}
	return nil
}

func classify(err error) retry.Decision {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return retry.Decision{Retry: true}
	case codes.ResourceExhausted:
		var remote sendError
		if errors.As(err, &remote) {
			return retry.Decision{Retry: true, RetryAfter: remote.retryAfter}
		}
		return retry.Decision{Retry: true}
	default:
		return retry.Decision{}
	}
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
	cause      error
	retryAfter *time.Duration
}

func (e sendError) Error() string { return "send push request: " + e.GRPCStatus().Code().String() }

func (e sendError) Unwrap() error { return e.cause }

func (e sendError) GRPCStatus() *status.Status {
	if remote, ok := status.FromError(e.cause); ok {
		return remote
	}
	return status.FromContextError(e.cause)
}
