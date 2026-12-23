//go:build integration

package integration_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/config"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/container"
	tripdomain "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/generated/trip/v1"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/model"
	positionsave "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/usecase/position/save"
)

func startInstance(t *testing.T, ctx context.Context) tripv1.TripServiceClient {
	t.Helper()
	const unused = "127.0.0.1:1"
	app, err := container.New(ctx, config.Config{
		LogLevel:    slog.LevelError + 1,
		DatabaseURL: os.Getenv("TEST_DATABASE_URL"), DatabaseMaxConns: 5,
		DatabaseMaxConnLifetime: time.Minute, DatabaseConnectTimeout: 5 * time.Second, DatabaseQueryTimeout: 3 * time.Second,
		PositionCheckInterval: time.Hour, PositionStaleAfter: time.Hour,
		PositionWorkers: 1, PositionQueueSize: 1, PositionScanBatchSize: 1,
		PushGRPCAddr: unused, PushRequestTimeout: time.Second, PushAttemptTimeout: time.Second,
		PushRetryMaxAttempts: 1, PushBackoffInitial: time.Millisecond, PushBackoffMax: time.Millisecond,
		PushBackoffMultiplier: 2, PushBackoffJitter: 0.2, PushRateLimitRPS: 1, PushRateLimitBurst: 1,
		PushBreakerFailureThreshold: 1, PushBreakerOpenTimeout: time.Second, PushBreakerSuccessThreshold: 1,
		BrokerBrokers: []string{unused}, BrokerRequestTimeout: 100 * time.Millisecond,
		TripEventsTopic: "trip.events.v1", TripCommandsTopic: "trip.commands.v1", TripCommandsDLQTopic: "trip.commands.v1.dlq",
		ConsumerGroup: "watch-instances", ConsumerWorkers: 1, ConsumerReconnectDelay: time.Hour, ConsumerReconnectMax: time.Hour,
		OutboxPollInterval: time.Hour, OutboxBatchSize: 1, OutboxRetention: time.Hour,
		WatchPositionsBuffer: 32, WatchPositionsDrainTimeout: time.Second, WatchPositionsPollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- app.GRPCServer.Serve(listener) }()
	app.StartBackground(ctx)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		app.BeginShutdown()
		app.GRPCServer.GracefulStop()
		if err := errors.Join(<-served, conn.Close(), app.StopBackground(stopCtx), app.Close(stopCtx)); err != nil {
			t.Error(err)
		}
	})
	return tripv1.NewTripServiceClient(conn)
}

func watchTrip(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, tripID string) grpc.ServerStreamingClient[tripv1.Position] {
	t.Helper()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: tripID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Header(); err != nil {
		t.Fatal(err)
	}
	return stream
}

func addPosition(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, tripID string) int64 {
	t.Helper()
	position, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{
		TripId: tripID, Coordinates: &tripv1.Coordinates{Latitude: 59.935, Longitude: 30.335},
		RecordedAt: timestamppb.New(time.Now().Add(-time.Second)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return position.GetId()
}

func TestWatchReceivesUpdatesSavedByAnotherInstance(t *testing.T) {
	usecases, pool := testUsecases(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	first, second := startInstance(t, ctx), startInstance(t, ctx)
	id := createActiveTrip(t, ctx, usecases, pool).ID.String()
	other := createActiveTrip(t, ctx, usecases, pool).ID.String()

	addPosition(t, ctx, first, id)
	streams := []grpc.ServerStreamingClient[tripv1.Position]{watchTrip(t, ctx, first, id), watchTrip(t, ctx, second, id)}
	otherStream := watchTrip(t, ctx, second, other)

	const updates = 20
	want := make([]int64, 0, updates)
	for i := range updates {
		writer := first
		if i%2 == 1 {
			writer = second
		}
		want = append(want, addPosition(t, ctx, writer, id))
	}
	if _, err := first.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id}); err != nil {
		t.Fatal(err)
	}
	for i, stream := range streams {
		for _, wantID := range want {
			position, err := stream.Recv()
			if err != nil || position.GetId() != wantID || position.GetTripId() != id {
				t.Fatalf("instance %d: Recv = (%v, %v), want position %d", i+1, position, err, wantID)
			}
		}
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("instance %d: Recv after finish = %v, want EOF", i+1, err)
		}
	}

	wantID := addPosition(t, ctx, first, other)
	if position, err := otherStream.Recv(); err != nil || position.GetId() != wantID {
		t.Fatalf("finishing one trip affected another: (%v, %v), want position %d", position, err, wantID)
	}
}

func TestListUpdatesReturnsNewPositionsAndCompletion(t *testing.T) {
	usecases, pool := testUsecases(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	repo, tx := positionRepository(pool)
	save := positionsave.New(repo, tx, nil, nil)
	savePositions := func(tripID uuid.UUID, recordedAt ...time.Time) []int64 {
		t.Helper()
		ids := make([]int64, 0, len(recordedAt))
		for _, at := range recordedAt {
			position, err := save.Save(ctx, tripID, tripdomain.Point{Latitude: 59.935, Longitude: 30.335}, at)
			if err != nil {
				t.Fatal(err)
			}
			ids = append(ids, position.ID)
		}
		return ids
	}
	active, completed, silent := createActiveTrip(t, ctx, usecases, pool).ID, createActiveTrip(t, ctx, usecases, pool).ID, createActiveTrip(t, ctx, usecases, pool).ID
	now := time.Now().UTC().Truncate(time.Microsecond)
	activeIDs := savePositions(active, now, now.Add(-time.Hour), now.Add(-time.Minute), now)
	completedIDs := savePositions(completed, now)
	silentIDs := savePositions(silent, now)
	if _, err := usecases.finish.Finish(ctx, completed); err != nil {
		t.Fatal(err)
	}

	for tripID, want := range map[uuid.UUID]int64{active: activeIDs[3], silent: silentIDs[0], uuid.New(): 0} {
		if got, err := repo.LastPositionID(ctx, tripID); err != nil || got != want {
			t.Fatalf("last position of trip %s: got (%d, %v), want %d", tripID, got, err, want)
		}
	}
	updates, err := repo.ListUpdates(ctx, []model.PositionCursor{
		{TripID: active, AfterID: activeIDs[0]}, {TripID: completed, AfterID: completedIDs[0]}, {TripID: silent, AfterID: silentIDs[0]},
	}, 2)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[uuid.UUID]model.TripUpdates, len(updates))
	for _, update := range updates {
		got[update.TripID] = update
	}
	if len(updates) != 2 || !got[completed].Completed || len(got[completed].Positions) != 0 || got[active].Completed {
		t.Fatalf("unexpected updates: %+v", updates)
	}
	positions := got[active].Positions
	if len(positions) != 2 || positions[0].ID != activeIDs[1] || positions[1].ID != activeIDs[2] {
		t.Fatalf("positions: got %+v, want IDs %v", positions, activeIDs[1:3])
	}
	if first := positions[0]; first.TripID != active || !first.RecordedAt.Equal(now.Add(-time.Hour)) ||
		first.Point != (tripdomain.Point{Latitude: 59.935, Longitude: 30.335}) {
		t.Fatalf("position fields: %+v", first)
	}
}
