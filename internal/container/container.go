package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	grpchealth "google.golang.org/grpc/health"

	"github.com/DaleCoopTP/grishin_lab1/internal/config"
	"github.com/DaleCoopTP/grishin_lab1/internal/consumer/tripcommands"
	tripdomain "github.com/DaleCoopTP/grishin_lab1/internal/domain/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/gateway/push"
	grpctransport "github.com/DaleCoopTP/grishin_lab1/internal/grpc"
	grpctrip "github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip"
	"github.com/DaleCoopTP/grishin_lab1/internal/grpc/trip/watchpositions"
	httptransport "github.com/DaleCoopTP/grishin_lab1/internal/http"
	"github.com/DaleCoopTP/grishin_lab1/internal/http/health"
	"github.com/DaleCoopTP/grishin_lab1/internal/http/middleware"
	httppositioncreate "github.com/DaleCoopTP/grishin_lab1/internal/http/position/create"
	httppositionlist "github.com/DaleCoopTP/grishin_lab1/internal/http/position/list"
	"github.com/DaleCoopTP/grishin_lab1/internal/http/ready"
	"github.com/DaleCoopTP/grishin_lab1/internal/http/response"
	httpcreate "github.com/DaleCoopTP/grishin_lab1/internal/http/trip/create"
	httpfinish "github.com/DaleCoopTP/grishin_lab1/internal/http/trip/finish"
	httpget "github.com/DaleCoopTP/grishin_lab1/internal/http/trip/get"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/circuitbreaker"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/kafka"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/postgres"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/postgres/transaction"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/ratelimit"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/retry"
	"github.com/DaleCoopTP/grishin_lab1/internal/infra/telemetry"
	"github.com/DaleCoopTP/grishin_lab1/internal/positionstream"
	outboxrepo "github.com/DaleCoopTP/grishin_lab1/internal/repository/outbox"
	triprepository "github.com/DaleCoopTP/grishin_lab1/internal/repository/trip"
	positionlist "github.com/DaleCoopTP/grishin_lab1/internal/usecase/position/list"
	positionsave "github.com/DaleCoopTP/grishin_lab1/internal/usecase/position/save"
	"github.com/DaleCoopTP/grishin_lab1/internal/usecase/trip/create"
	"github.com/DaleCoopTP/grishin_lab1/internal/usecase/trip/finish"
	"github.com/DaleCoopTP/grishin_lab1/internal/usecase/trip/get"
	outboxworker "github.com/DaleCoopTP/grishin_lab1/internal/worker/outbox"
	"github.com/DaleCoopTP/grishin_lab1/internal/worker/positions"
)

type Container struct {
	Server         *http.Server
	GRPCServer     *grpc.Server
	GRPCHealth     *grpchealth.Server
	Logger         *slog.Logger
	positions      *positions.Service
	streams        *positionstream.Hub
	commands       *kafka.Consumer
	stopCommands   func(context.Context) error
	outbox         *outboxworker.Worker
	stopOutbox     func(context.Context) error
	closeResources func(context.Context)
	closeOnce      sync.Once
	closed         chan struct{}
}

type tripCompletion func(context.Context, tripdomain.Trip)

func (fn tripCompletion) Completed(ctx context.Context, value tripdomain.Trip) { fn(ctx, value) }

type positionSaved func(context.Context, tripdomain.Position)

func (fn positionSaved) Saved(ctx context.Context, value tripdomain.Position) { fn(ctx, value) }

func New(ctx context.Context, cfg config.Config) (_ *Container, err error) {
	logger := telemetry.NewLogger(cfg.LogLevel)
	sdk := telemetry.NewSDK(ctx, logger)
	var closePool, closeBroker func()
	var closePush func() error
	var lag metric.Registration
	closeResources := func(ctx context.Context) {
		if lag != nil {
			if err := lag.Unregister(); err != nil {
				logger.WarnContext(ctx, "consumer lag observer close failed", "error", err)
			}
		}
		if closeBroker != nil {
			closeBroker()
		}
		if closePush != nil {
			if err := closePush(); err != nil {
				logger.WarnContext(ctx, "Push Service connection close failed", "error", err)
			}
		}
		if err := sdk.Shutdown(ctx); err != nil {
			logger.WarnContext(ctx, "telemetry shutdown failed", "error.type", fmt.Sprintf("%T", err))
		}
		if closePool != nil {
			closePool()
		}
	}
	defer func() {
		if err != nil {
			closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
			defer cancel()
			closeResources(closeCtx)
		}
	}()
	meter := sdk.Metrics.Meter("trip-service")
	queryTracer, err := postgres.NewQueryTracer(sdk.Traces, meter)
	if err != nil {
		return nil, err
	}
	pool, err := postgres.Open(ctx, cfg, queryTracer)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	closePool = pool.Close
	txManager := transaction.NewTxManager(pool, cfg.DatabaseQueryTimeout)
	repository := triprepository.NewRepository(txManager, cfg.DatabaseQueryTimeout)
	events, err := telemetry.NewTripEvents(meter, logger, repository)
	if err != nil {
		return nil, err
	}
	retryPolicy, err := retry.New(retry.Config{
		MaxAttempts: cfg.PushRetryMaxAttempts, Initial: cfg.PushBackoffInitial, Max: cfg.PushBackoffMax,
		Multiplier: cfg.PushBackoffMultiplier, Jitter: cfg.PushBackoffJitter,
	}, meter, logger)
	if err != nil {
		return nil, fmt.Errorf("create retry policy: %w", err)
	}
	broker, err := kafka.NewProducer(cfg.BrokerBrokers, cfg.BrokerRequestTimeout, retryPolicy)
	if err != nil {
		return nil, err
	}
	closeBroker = broker.Close
	kafkaTracer := sdk.Traces.Tracer("trip-service/kafka")
	outboxRepository := outboxrepo.New(txManager, cfg.DatabaseQueryTimeout)
	outboxSender, err := kafka.NewOutboxSender(broker, cfg.TripEventsTopic, kafkaTracer, meter)
	if err != nil {
		return nil, err
	}
	outboxWorker, err := outboxworker.New(outboxworker.Config{
		PollInterval: cfg.OutboxPollInterval, BatchSize: cfg.OutboxBatchSize, PublishTimeout: cfg.BrokerRequestTimeout,
	}, txManager, outboxRepository, outboxSender, retryPolicy, meter, logger)
	if err != nil {
		return nil, err
	}
	publisher := kafka.NewPublisher(broker, retryPolicy)
	positionEvents, err := telemetry.NewPositionEvents(meter, logger)
	if err != nil {
		return nil, err
	}
	pushLimiter, err := ratelimit.New(cfg.PushRateLimitRPS, cfg.PushRateLimitBurst, push.Operation, meter, logger)
	if err != nil {
		return nil, err
	}
	breaker, err := circuitbreaker.New(ctx, circuitbreaker.Config{
		FailureThreshold: cfg.PushBreakerFailureThreshold, OpenTimeout: cfg.PushBreakerOpenTimeout,
		SuccessThreshold: cfg.PushBreakerSuccessThreshold,
	}, meter)
	if err != nil {
		return nil, err
	}
	pushClient, err := push.New(push.Config{
		Address: cfg.PushGRPCAddr, RequestTimeout: cfg.PushRequestTimeout, AttemptTimeout: cfg.PushAttemptTimeout,
	}, retryPolicy, pushLimiter, breaker, sdk.Traces.Tracer("trip-service/push"), meter)
	if err != nil {
		return nil, err
	}
	closePush = pushClient.Close
	positionRequests, err := telemetry.NewPositionRequests(meter)
	if err != nil {
		return nil, err
	}
	poller := positions.New(positions.Config{
		CheckInterval:  cfg.PositionCheckInterval,
		StaleAfter:     cfg.PositionStaleAfter,
		Workers:        cfg.PositionWorkers,
		QueueSize:      cfg.PositionQueueSize,
		ScanBatchSize:  cfg.PositionScanBatchSize,
		RequestTimeout: cfg.PushRequestTimeout,
	}, repository, pushClient, positionRequests, logger, positions.WithTracer(sdk.Traces.Tracer("trip-service/positions")))
	if err := positionRequests.ObservePool(poller); err != nil {
		return nil, err
	}
	createTrip := create.New(repository, txManager, events)
	commandHandler, err := tripcommands.New(createTrip, publisher.Publish, cfg.TripCommandsDLQTopic, cfg.BrokerRequestTimeout, logger, meter)
	if err != nil {
		return nil, err
	}
	commands := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: cfg.BrokerBrokers, Topic: cfg.TripCommandsTopic, Group: cfg.ConsumerGroup,
		Workers: cfg.ConsumerWorkers, RequestTimeout: cfg.BrokerRequestTimeout, ReconnectDelay: cfg.ConsumerReconnectDelay,
	}, commandHandler.Handle, logger, kafkaTracer)
	lag, err = kafka.ObserveConsumerLag(meter, broker, cfg.ConsumerGroup, cfg.TripCommandsTopic, cfg.BrokerRequestTimeout)
	if err != nil {
		return nil, fmt.Errorf("register consumer lag: %w", err)
	}
	getTrip := get.New(repository)
	streams := positionstream.New(cfg.WatchPositionsBuffer)
	finishTrip := finish.New(repository, txManager, outboxRepository, tripCompletion(func(ctx context.Context, value tripdomain.Trip) {
		streams.Finish(value.ID)
		events.Completed(ctx, value.ID)
	}))
	savePosition := positionsave.New(repository, txManager, poller, positionSaved(func(ctx context.Context, value tripdomain.Position) {
		streams.Publish(value)
		positionEvents.Saved(ctx, value)
	}))
	listPositions := positionlist.New(repository)
	writer := response.New()
	createHandler := httpcreate.New(createTrip, writer)
	getHandler := httpget.New(getTrip, writer)
	finishHandler := httpfinish.New(finishTrip, writer)
	createPositionHandler := httppositioncreate.New(savePosition, writer)
	listPositionsHandler := httppositionlist.New(listPositions, writer)
	healthHandler := health.New(writer)
	readyHandler := ready.New(pool, cfg.DatabaseQueryTimeout, writer)
	router := httptransport.NewRouter(createHandler, getHandler, finishHandler,
		createPositionHandler, listPositionsHandler, healthHandler, readyHandler, writer)
	handler, err := middleware.Wrap(router, writer, logger, sdk.Traces, meter)
	if err != nil {
		return nil, err
	}
	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
		ReadTimeout:       cfg.HTTPReadTimeout,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}
	watcher := watchpositions.New(streams, cfg.WatchPositionsDrainTimeout, getTrip.Get)
	grpcService := grpctrip.New(createTrip, getTrip, finishTrip, savePosition, listPositions, watcher)
	grpcServer, grpcHealth, err := grpctransport.NewServer(grpcService, logger, sdk.Traces.Tracer("trip-service/grpc"), meter)
	if err != nil {
		return nil, err
	}

	return &Container{
		Server:         server,
		GRPCServer:     grpcServer,
		GRPCHealth:     grpcHealth,
		Logger:         logger,
		positions:      poller,
		streams:        streams,
		commands:       commands,
		outbox:         outboxWorker,
		closeResources: closeResources,
		closed:         make(chan struct{}),
	}, nil
}

func (c *Container) BeginShutdown() {
	c.GRPCHealth.Shutdown()
	c.streams.Close()
}

func (c *Container) StartBackground(ctx context.Context) {
	ctx = context.WithoutCancel(ctx)
	if c.positions != nil {
		c.positions.Start(ctx)
	}
	if c.commands != nil && c.stopCommands == nil {
		c.stopCommands = c.commands.Start(ctx)
	}
	if c.outbox != nil && c.stopOutbox == nil {
		c.stopOutbox = c.outbox.Start(ctx)
	}
}

func (c *Container) StopBackground(ctx context.Context) error {
	var workers sync.WaitGroup
	var positionsErr, commandsErr, outboxErr error
	if c.positions != nil {
		workers.Go(func() { positionsErr = c.positions.Stop(ctx) })
	}
	if c.stopCommands != nil {
		workers.Go(func() { commandsErr = c.stopCommands(ctx) })
	}
	if c.stopOutbox != nil {
		workers.Go(func() { outboxErr = c.stopOutbox(ctx) })
	}
	workers.Wait()
	return errors.Join(positionsErr, commandsErr, outboxErr)
}

func (c *Container) Close(ctx context.Context) error {
	c.closeOnce.Do(func() {
		go func() {
			c.closeResources(ctx)
			close(c.closed)
		}()
	})
	select {
	case <-c.closed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("close application resources: %w", ctx.Err())
	}
}
