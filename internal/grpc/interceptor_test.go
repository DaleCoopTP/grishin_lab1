package grpc

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/domainerror"
)

func TestUnaryInterceptorObservesInternalErrors(t *testing.T) {
	const internalMessage = "internal server error"
	const storageDetails = "database operation failed"
	const panicDetails = "panic details"
	cases := []struct {
		name    string
		handler grpc.UnaryHandler
		log     string
	}{
		{"storage failure", func(context.Context, any) (any, error) {
			return nil, domainerror.Status(errors.New(storageDetails))
		}, storageDetails},
		{"panic", func(context.Context, any) (any, error) { panic(panicDetails) }, "error.type"},
	}
	const traceID = "7e7790107bb93ff14be971a6b2b84f37"
	const parentID = "221fea5676a03550"
	const traceState = "example=opaque"
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			spans := tracetest.NewSpanRecorder()
			tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
			reader := sdkmetric.NewManualReader()
			metrics := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			duration, err := metrics.Meter("test").Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
			if err != nil {
				t.Fatal(err)
			}
			i := serverInterceptor{logger: slog.New(slog.NewJSONHandler(&logs, nil)), tracer: tracer.Tracer("test"), duration: duration}
			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("traceparent", "00-"+traceID+"-"+parentID+"-01", "tracestate", traceState))
			_, err = i.unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: tripv1.TripService_GetTrip_FullMethodName}, tc.handler)
			if got := status.Convert(err); got.Code() != codes.Internal || got.Message() != internalMessage {
				t.Fatalf("status = %v", got)
			}

			const method = "tripgo.trip.v1.TripService/GetTrip"
			if got := logs.String(); !strings.Contains(got, tc.log) || !strings.Contains(got, method) || strings.Contains(got, panicDetails) {
				t.Fatalf("log entry = %s", got)
			}
			ended := spans.Ended()
			if len(ended) != 1 || ended[0].Name() != method || ended[0].SpanKind() != trace.SpanKindServer || ended[0].Status().Code != otelcodes.Error {
				t.Fatalf("ended spans = %v", ended)
			}
			if parent := ended[0].Parent(); !parent.IsRemote() || parent.SpanID().String() != parentID ||
				ended[0].SpanContext().TraceID().String() != traceID || ended[0].SpanContext().TraceState().String() != traceState {
				t.Fatalf("span did not continue incoming trace: parent %v, span %v", parent, ended[0].SpanContext())
			}
			var collected metricdata.ResourceMetrics
			if err := reader.Collect(t.Context(), &collected); err != nil {
				t.Fatal(err)
			}
			if len(collected.ScopeMetrics) != 1 || len(collected.ScopeMetrics[0].Metrics) != 1 {
				t.Fatalf("expected one metric, got %v", collected)
			}
			histogram := collected.ScopeMetrics[0].Metrics[0].Data.(metricdata.Histogram[float64])
			want := attribute.NewSet(attribute.String(methodKey, method), attribute.Int(statusKey, int(codes.Internal)))
			if pts := histogram.DataPoints; len(pts) != 1 || pts[0].Count != 1 || !pts[0].Attributes.Equals(&want) {
				t.Fatalf("histogram points = %v", pts)
			}
		})
	}
}
