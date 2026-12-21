package grpc

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	methodKey = "rpc.method"
	statusKey = "rpc.grpc.status_code"
)

type serverInterceptor struct {
	logger   *slog.Logger
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

func (i serverInterceptor) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	return i.invoke(ctx, info.FullMethod, func(ctx context.Context) (any, error) {
		return handler(ctx, req)
	})
}

func (i serverInterceptor) stream(service any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	_, err := i.invoke(stream.Context(), info.FullMethod, func(ctx context.Context) (any, error) {
		return nil, handler(service, tracedStream{ServerStream: stream, ctx: ctx})
	})
	return err
}

type tracedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s tracedStream) Context() context.Context { return s.ctx }

func (i serverInterceptor) invoke(ctx context.Context, fullMethod string, handler func(context.Context) (any, error)) (response any, err error) {
	start := time.Now()
	ctx = extractTrace(ctx)
	method := strings.TrimPrefix(fullMethod, "/")
	methodAttr := attribute.String(methodKey, method)
	ctx, span := i.tracer.Start(ctx, method, trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("rpc.system", "grpc"), methodAttr))
	defer span.End()
	defer func() {
		var stack []byte
		if recover() != nil {
			stack = debug.Stack()
			response = nil
			err = status.Error(codes.Internal, "internal server error")
		}
		result, ok := status.FromError(err)
		if !ok {
			result = status.FromContextError(err)
		}
		code := result.Code()
		statusAttr := attribute.Int(statusKey, int(code))
		span.SetAttributes(statusAttr)
		elapsed := time.Since(start)
		i.duration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(methodAttr, statusAttr))
		level := slog.LevelInfo
		if serverFailure(code) {
			span.SetStatus(otelcodes.Error, code.String())
			level = slog.LevelError
		}
		i.log(ctx, level, method, code, elapsed, err, stack)
	}()
	return handler(ctx)
}

func extractTrace(ctx context.Context) context.Context {
	headers, _ := metadata.FromIncomingContext(ctx)
	parent := headers.Get("traceparent")
	if len(parent) != 1 {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{
		"traceparent": parent[0],
		"tracestate":  strings.Join(headers.Get("tracestate"), ","),
	})
}

func serverFailure(code codes.Code) bool {
	switch code {
	case codes.Unknown, codes.DeadlineExceeded, codes.Unimplemented, codes.Internal, codes.Unavailable, codes.DataLoss:
		return true
	default:
		return false
	}
}

func (i serverInterceptor) log(ctx context.Context, level slog.Level, method string, code codes.Code, elapsed time.Duration, err error, stack []byte) {
	attrs := []slog.Attr{
		slog.String(methodKey, method),
		slog.Int(statusKey, int(code)),
		slog.Int64("duration_ms", elapsed.Milliseconds()),
	}
	if len(stack) > 0 {
		attrs = append(attrs, slog.String("error.type", "panic"), slog.String("stack", string(stack)))
	} else if level == slog.LevelError && err != nil {
		cause := errors.Unwrap(err)
		if cause == nil {
			cause = err
		}
		attrs = append(attrs, slog.String("error", cause.Error()))
	}
	i.logger.LogAttrs(ctx, level, "gRPC request handled", attrs...)
}
