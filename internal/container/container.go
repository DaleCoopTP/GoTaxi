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

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/auth"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/config"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/consumer/tripcommands"
	tripdomain "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/gateway/push"
	grpctransport "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/grpc"
	grpctrip "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/grpc/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/grpc/trip/watchpositions"
	httptransport "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http/health"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http/middleware"
	httppositioncreate "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http/position/create"
	httppositionlist "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http/position/list"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http/ready"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http/response"
	httpcreate "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http/trip/create"
	httpfinish "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http/trip/finish"
	httpget "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/http/trip/get"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/circuitbreaker"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/kafka"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/postgres"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/postgres/transaction"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/ratelimit"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/retry"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/telemetry"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/positionstream"
	outboxrepo "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/repository/outbox"
	triprepository "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/repository/trip"
	positionlist "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/usecase/position/list"
	positionsave "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/usecase/position/save"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/usecase/trip/create"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/usecase/trip/finish"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/usecase/trip/get"
	outboxworker "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/worker/outbox"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/worker/positionfeed"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/worker/positions"
)

type Container struct {
	Server         *http.Server
	GRPCServer     *grpc.Server
	GRPCHealth     *grpchealth.Server
	Logger         *slog.Logger
	positions      *positions.Service
	streams        *positionstream.Hub
	feed           *positionfeed.Worker
	stopFeed       func(context.Context) error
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
		PollInterval: cfg.OutboxPollInterval, BatchSize: cfg.OutboxBatchSize, Concurrency: cfg.OutboxBatchSize,
		PublishTimeout: cfg.BrokerRequestTimeout, Retention: cfg.OutboxRetention,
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
		ReconnectMaxDelay: cfg.ConsumerReconnectMax,
	}, commandHandler.Handle, logger, kafkaTracer)
	lag, err = kafka.ObserveConsumerLag(meter, broker, cfg.ConsumerGroup, cfg.TripCommandsTopic, cfg.BrokerRequestTimeout)
	if err != nil {
		return nil, fmt.Errorf("register consumer lag: %w", err)
	}
	getTrip := get.New(repository)
	streams := positionstream.New(cfg.WatchPositionsBuffer)
	feed, err := positionfeed.New(positionfeed.Config{
		PollInterval: cfg.WatchPositionsPollInterval, BatchSize: cfg.WatchPositionsBuffer,
	}, repository, streams, logger)
	if err != nil {
		return nil, err
	}
	finishTrip := finish.New(repository, txManager, outboxRepository, tripCompletion(func(ctx context.Context, value tripdomain.Trip) {
		events.Completed(ctx, value.ID)
	}))
	savePosition := positionsave.New(repository, txManager, poller, positionEvents)
	listPositions := positionlist.New(repository)
	if cfg.AuthMockEnabled {
		logger.WarnContext(ctx, "mock authorization is enabled: tokens are not verified")
	}
	trips := auth.New(cfg.AuthMockEnabled, auth.MockAuthenticator{}, createTrip, getTrip, finishTrip, savePosition, listPositions)
	writer := response.New()
	createHandler := httpcreate.New(trips, writer)
	getHandler := httpget.New(trips, writer)
	finishHandler := httpfinish.New(trips, writer)
	createPositionHandler := httppositioncreate.New(trips, writer)
	listPositionsHandler := httppositionlist.New(trips, writer)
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
	watcher := watchpositions.New(streams, cfg.WatchPositionsDrainTimeout, repository.LastPositionID, trips.Get)
	grpcService := grpctrip.New(trips, trips, trips, trips, trips, watcher)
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
		feed:           feed,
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
	if c.feed != nil && c.stopFeed == nil {
		c.stopFeed = c.feed.Start(ctx)
	}
}

func (c *Container) StopBackground(ctx context.Context) error {
	var workers sync.WaitGroup
	var positionsErr, commandsErr, outboxErr, feedErr error
	if c.positions != nil {
		workers.Go(func() { positionsErr = c.positions.Stop(ctx) })
	}
	if c.stopCommands != nil {
		workers.Go(func() { commandsErr = c.stopCommands(ctx) })
	}
	if c.stopOutbox != nil {
		workers.Go(func() { outboxErr = c.stopOutbox(ctx) })
	}
	if c.stopFeed != nil {
		workers.Go(func() { feedErr = c.stopFeed(ctx) })
	}
	workers.Wait()
	return errors.Join(positionsErr, commandsErr, outboxErr, feedErr)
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
