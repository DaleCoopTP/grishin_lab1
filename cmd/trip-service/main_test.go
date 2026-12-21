package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
)

func TestDrainServersWaitsForActiveRequests(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	httpListener, grpcListener, err := listen(ctx, "127.0.0.1:0", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = httpListener.Close()
		_ = grpcListener.Close()
	})

	httpStarted, grpcStarted := make(chan struct{}), make(chan struct{})
	httpRelease, grpcRelease := make(chan struct{}), make(chan struct{})
	httpDraining, grpcDraining := make(chan struct{}), make(chan struct{})
	httpServer := &http.Server{
		ReadHeaderTimeout: time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			close(httpStarted)
			select {
			case <-httpRelease:
				w.WriteHeader(http.StatusNoContent)
			case <-r.Context().Done():
			}
		}),
	}
	httpServer.RegisterOnShutdown(func() { close(httpDraining) })
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		close(grpcStarted)
		select {
		case <-grpcRelease:
			return handler(ctx, req)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	healthv1.RegisterHealthServer(grpcServer, health.NewServer())
	t.Cleanup(func() {
		_ = httpServer.Close()
		grpcServer.Stop()
	})

	serveErr := make(chan error, 2)
	go serveTransport("HTTP", serveErr, http.ErrServerClosed, func() error { return httpServer.Serve(httpListener) })
	go serveTransport("gRPC", serveErr, grpc.ErrServerStopped, func() error {
		return grpcServer.Serve(&notifyingListener{Listener: grpcListener, closed: grpcDraining})
	})

	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+httpListener.Addr().String(), http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	httpResult := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(httpRequest)
		if err == nil {
			err = resp.Body.Close()
			if resp.StatusCode != http.StatusNoContent {
				err = fmt.Errorf("HTTP status = %d", resp.StatusCode)
			}
		}
		httpResult <- err
	}()
	conn, err := grpc.NewClient("passthrough:///"+grpcListener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	grpcResult := make(chan error, 1)
	go func() {
		_, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{})
		grpcResult <- err
	}()

	await(t, ctx, httpStarted)
	await(t, ctx, grpcStarted)
	done := make(chan error, 1)
	go func() { done <- drainServers(ctx, httpServer, grpcServer) }()
	await(t, ctx, httpDraining)
	await(t, ctx, grpcDraining)

	close(httpRelease)
	if err := await(t, ctx, httpResult); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		t.Fatalf("shutdown completed before the gRPC handler finished: %v", err)
	default:
	}
	close(grpcRelease)
	for _, result := range []<-chan error{grpcResult, done, serveErr, serveErr} {
		if err := await(t, ctx, result); err != nil {
			t.Fatal(err)
		}
	}
}

func await[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

type notifyingListener struct {
	net.Listener
	closed chan struct{}
	once   sync.Once
}

func (l *notifyingListener) Close() error {
	err := l.Listener.Close()
	l.once.Do(func() { close(l.closed) })
	return err
}
