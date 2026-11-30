package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/DaleCoopTP/grishin_lab1/internal/config"
	"github.com/DaleCoopTP/grishin_lab1/internal/container"
)

func main() {
	os.Exit(exitCode())
}

func exitCode() int {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, "configuration:", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	app, err := container.New(ctx, cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "initialize application:", err)
		return 1
	}
	if err := run(ctx, cfg, app); err != nil {
		app.Logger.Error("service stopped with error", "error", err)
		return 1
	}
	return 0
}

func run(ctx context.Context, cfg config.Config, app *container.Container) error {
	httpListener, grpcListener, err := listen(ctx, app.Server.Addr, cfg.GRPCAddr)
	if err != nil {
		return errors.Join(err, shutdown(ctx, cfg.ShutdownTimeout, app, nil, 0))
	}
	serveErr := make(chan error, 2)
	go serveTransport("HTTP", serveErr, http.ErrServerClosed, func() error { return app.Server.Serve(httpListener) })
	go serveTransport("gRPC", serveErr, grpc.ErrServerStopped, func() error { return app.GRPCServer.Serve(grpcListener) })
	app.Logger.Info("HTTP server started", "address", httpListener.Addr().String())
	app.Logger.Info("gRPC server started", "address", grpcListener.Addr().String())
	app.StartBackground(ctx)

	pending := cap(serveErr)
	select {
	case err = <-serveErr:
		pending--
	case <-ctx.Done():
	}
	return errors.Join(err, shutdown(ctx, cfg.ShutdownTimeout, app, serveErr, pending))
}

func listen(ctx context.Context, httpAddr, grpcAddr string) (httpListener, grpcListener net.Listener, err error) {
	var cfg net.ListenConfig
	httpListener, err = cfg.Listen(ctx, "tcp", httpAddr)
	if err != nil {
		return nil, nil, fmt.Errorf("listen HTTP on %s: %w", httpAddr, err)
	}
	grpcListener, err = cfg.Listen(ctx, "tcp", grpcAddr)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("listen gRPC on %s: %w", grpcAddr, err), httpListener.Close())
	}
	return httpListener, grpcListener, nil
}

func serveTransport(name string, result chan<- error, stopped error, serve func() error) {
	if err := serve(); err != nil && !errors.Is(err, stopped) {
		result <- fmt.Errorf("serve %s: %w", name, err)
		return
	}
	result <- nil
}

func shutdown(ctx context.Context, timeout time.Duration, app *container.Container, serveErr <-chan error, pending int) error {
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	app.Logger.Info("graceful shutdown started")
	app.GRPCHealth.Shutdown()

	done := make(chan error, 1)
	go func() {
		err := drainServers(shutdownCtx, app.Server, app.GRPCServer)
		for range pending {
			err = errors.Join(err, <-serveErr)
		}
		done <- errors.Join(err, app.StopBackground(shutdownCtx), app.Close(shutdownCtx))
	}()

	var err error
	select {
	case err = <-done:
		if shutdownCtx.Err() == nil {
			if err == nil {
				app.Logger.Info("graceful shutdown completed")
			}
			return err
		}
	case <-shutdownCtx.Done():
	}
	// The process must be able to exit even when a request ignores cancellation.
	go func() { _ = app.Server.Close() }()
	go app.GRPCServer.Stop()
	return errors.Join(err, fmt.Errorf("graceful shutdown exceeded %s: %w", timeout, shutdownCtx.Err()))
}

func drainServers(ctx context.Context, httpServer *http.Server, grpcServer *grpc.Server) error {
	grpcDone := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(grpcDone)
	}()
	err := httpServer.Shutdown(ctx)
	if err != nil {
		err = errors.Join(fmt.Errorf("shutdown HTTP: %w", err), httpServer.Close())
	}
	<-grpcDone
	return err
}
