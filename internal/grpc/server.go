package grpc

import (
	"fmt"
	"log/slog"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/DaleCoopTP/grishin_lab1/internal/generated/trip/v1"
)

func NewServer(service tripv1.TripServiceServer, logger *slog.Logger, tracer trace.Tracer, meter metric.Meter) (*grpc.Server, *health.Server, error) {
	duration, err := meter.Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, nil, fmt.Errorf("create gRPC server duration histogram: %w", err)
	}
	interceptor := serverInterceptor{logger: logger, tracer: tracer, duration: duration}
	server := grpc.NewServer(grpc.UnaryInterceptor(interceptor.unary), grpc.StreamInterceptor(interceptor.stream))
	tripv1.RegisterTripServiceServer(server, service)
	healthService := health.NewServer()
	healthService.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, healthService)
	reflection.Register(server)
	return server, healthService, nil
}
