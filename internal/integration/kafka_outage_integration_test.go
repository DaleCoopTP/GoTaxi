//go:build integration

package integration_test

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/consumer/tripcommands"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/kafka"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/retry"
)

func TestKafkaCommandsSurviveDatabaseOutage(t *testing.T) {
	database := &databaseSwitch{}
	usecases, pool := testConfiguredUsecases(t, func(cfg *pgxpool.Config) { cfg.ConnConfig.DialFunc = database.dial })
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	broker, err := redpanda.Run(ctx, "docker.redpanda.com/redpandadata/redpanda:v25.3.11")
	testcontainers.CleanupContainer(t, broker)
	if err != nil {
		t.Fatal(err)
	}
	addr, err := broker.KafkaSeedBroker(ctx)
	if err != nil {
		t.Fatal(err)
	}

	const (
		commands = "trip.commands.v1"
		dlq      = "trip.commands.v1.dlq"
		group    = "trip-service"
		timeout  = 3 * time.Second
		count    = 5
	)
	client, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	if _, err := admin.CreateTopics(ctx, 1, 1, nil, commands, dlq); err != nil {
		t.Fatal(err)
	}

	meter, logger := noop.NewMeterProvider().Meter("test"), slog.New(slog.DiscardHandler)
	policy, err := retry.New(retry.Config{
		MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: 0.2,
	}, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kafka.NewProducer([]string{addr}, timeout, policy)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	handler, err := tripcommands.New(usecases.create, kafka.NewPublisher(producer, policy).Publish, dlq, timeout, logger, meter)
	if err != nil {
		t.Fatal(err)
	}
	var failures atomic.Int32
	startConsumer := func() (stop func()) {
		stopConsumer := kafka.NewConsumer(kafka.ConsumerConfig{
			Brokers: []string{addr}, Group: group, Topic: commands, Workers: 3, RequestTimeout: timeout,
			ReconnectDelay: 20 * time.Millisecond, ReconnectMaxDelay: 200 * time.Millisecond,
		}, func(ctx context.Context, record *kgo.Record) error {
			err := handler.Handle(ctx, record)
			if err != nil {
				failures.Add(1)
			}
			return err
		}, logger, tracenoop.NewTracerProvider().Tracer("test")).Start(ctx)
		return sync.OnceFunc(func() {
			stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := stopConsumer(stopCtx); err != nil {
				t.Error(err)
			}
		})
	}
	awaitFailures := func(want int32) {
		t.Helper()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for failures.Load() < want {
			select {
			case <-ctx.Done():
				t.Fatalf("got %d failed attempts, want %d", failures.Load(), want)
			case <-ticker.C:
			}
		}
	}

	database.cut()
	records, commandIDs, drivers := make([]*kgo.Record, count), make([]uuid.UUID, count), make([]uuid.UUID, count)
	for i := range count {
		commandIDs[i], drivers[i] = uuid.New(), uuid.New()
		cleanupDriver(t, pool, drivers[i])
		records[i] = commandRecord(commandIDs[i], drivers[i])
	}
	defer database.restore()
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	stop := startConsumer()
	defer func() { stop() }()
	awaitFailures(3)
	stop()
	offsets, err := admin.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	if commit, ok := offsets.Lookup(commands, 0); ok && commit.At > 0 {
		t.Fatalf("offset %d was committed while the database was unavailable", commit.At)
	}

	stop = startConsumer()
	awaitFailures(failures.Load() + 2)
	database.restore()
	awaitCommandOffset(t, ctx, admin, group, commands, count)

	var trips, processed int
	const query = `
		SELECT (SELECT count(*) FROM trips WHERE driver_id = ANY($1)),
		       (SELECT count(*) FROM processed_commands WHERE command_id = ANY($2))`
	if err := pool.QueryRow(ctx, query, drivers, commandIDs).Scan(&trips, &processed); err != nil {
		t.Fatal(err)
	}
	if trips != count || processed != count {
		t.Fatalf("got %d trips and %d processed commands, want %d", trips, processed, count)
	}
	ends, err := admin.ListEndOffsets(ctx, dlq)
	if err != nil {
		t.Fatal(err)
	}
	if end, ok := ends.Lookup(dlq, 0); !ok || end.Err != nil || end.Offset != 0 {
		t.Fatalf("DLQ is not empty: %+v", end)
	}
}

type databaseSwitch struct {
	mu    sync.Mutex
	down  bool
	conns []net.Conn
}

func (s *databaseSwitch) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return nil, errors.New("database unavailable")
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, network, addr)
	if err == nil {
		s.conns = append(s.conns, conn)
	}
	return conn, err
}

func (s *databaseSwitch) cut() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = true
	for _, conn := range s.conns {
		_ = conn.Close()
	}
	s.conns = nil
}

func (s *databaseSwitch) restore() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = false
}
