package positionfeed_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/trip"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/model"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/positionstream"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/worker/positionfeed"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type fakeRepository struct {
	calls     int
	err       error
	completed bool
	positions []trip.Position
}

func (r *fakeRepository) ListUpdates(_ context.Context, cursors []model.PositionCursor, limit int) ([]model.TripUpdates, error) {
	r.calls++
	if r.err != nil {
		return nil, r.err
	}
	update := model.TripUpdates{TripID: cursors[0].TripID, Completed: r.completed}
	for _, position := range r.positions {
		if position.ID > cursors[0].AfterID && len(update.Positions) < limit {
			update.Positions = append(update.Positions, position)
		}
	}
	return []model.TripUpdates{update}, nil
}

func newWorker(t *testing.T, repo *fakeRepository, hub *positionstream.Hub, batchSize int) *positionfeed.Worker {
	t.Helper()
	worker, err := positionfeed.New(positionfeed.Config{PollInterval: time.Millisecond, BatchSize: batchSize}, repo, hub, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return worker
}

func subscribe(t *testing.T, hub *positionstream.Hub, tripID uuid.UUID, afterID int64) *positionstream.Subscription {
	t.Helper()
	sub, err := hub.Subscribe(tripID, afterID)
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

func poll(t *testing.T, worker *positionfeed.Worker) {
	t.Helper()
	if err := worker.Poll(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func assertBuffered(t *testing.T, sub *positionstream.Subscription, want ...int64) {
	t.Helper()
	if got := len(sub.Updates()); got != len(want) {
		t.Fatalf("buffered positions: got %d, want %d", got, len(want))
	}
	for _, id := range want {
		if got := <-sub.Updates(); got.ID != id {
			t.Fatalf("position: got %d, want %d", got.ID, id)
		}
	}
}

func isDone(sub *positionstream.Subscription) bool {
	select {
	case <-sub.Done():
		return true
	default:
		return false
	}
}

func TestPollSkipsDatabaseWithoutSubscribers(t *testing.T) {
	repo := &fakeRepository{}
	poll(t, newWorker(t, repo, positionstream.New(1), 1))
	if repo.calls != 0 {
		t.Fatalf("database calls: got %d, want 0", repo.calls)
	}
}

func TestPollDeliversEachPositionOnceFromSubscriptionPoint(t *testing.T) {
	hub, tripID := positionstream.New(4), uuid.New()
	repo := &fakeRepository{positions: []trip.Position{{ID: 1, TripID: tripID}, {ID: 2, TripID: tripID}, {ID: 3, TripID: tripID}}}
	worker := newWorker(t, repo, hub, 4)
	early, late := subscribe(t, hub, tripID, 1), subscribe(t, hub, tripID, 2)
	poll(t, worker)
	poll(t, worker)
	assertBuffered(t, early, 2, 3)
	assertBuffered(t, late, 3)
}

func TestPollRecoversMissedPositionsAfterFailure(t *testing.T) {
	hub, tripID := positionstream.New(4), uuid.New()
	repo := &fakeRepository{err: errors.New("database is down")}
	worker := newWorker(t, repo, hub, 4)
	sub := subscribe(t, hub, tripID, 0)
	if err := worker.Poll(t.Context()); !errors.Is(err, repo.err) {
		t.Fatalf("poll error: got %v, want %v", err, repo.err)
	}
	if isDone(sub) {
		t.Fatal("database failure closed the subscription")
	}
	repo.err = nil
	repo.positions = []trip.Position{{ID: 1, TripID: tripID}, {ID: 2, TripID: tripID}}
	poll(t, worker)
	assertBuffered(t, sub, 1, 2)
}

func TestPollFinishesOnlyAfterRemainingPositions(t *testing.T) {
	hub, tripID := positionstream.New(2), uuid.New()
	repo := &fakeRepository{completed: true, positions: []trip.Position{{ID: 1, TripID: tripID}, {ID: 2, TripID: tripID}, {ID: 3, TripID: tripID}}}
	worker := newWorker(t, repo, hub, 2)
	sub := subscribe(t, hub, tripID, 0)
	poll(t, worker)
	if isDone(sub) {
		t.Fatal("subscription finished before the last position")
	}
	assertBuffered(t, sub, 1, 2)
	poll(t, worker)
	assertBuffered(t, sub, 3)
	if !isDone(sub) || sub.Err() != nil {
		t.Fatalf("subscription after finish: done %t, error %v", isDone(sub), sub.Err())
	}
}

func TestStartPollsUntilStopped(t *testing.T) {
	hub, tripID := positionstream.New(1), uuid.New()
	worker := newWorker(t, &fakeRepository{positions: []trip.Position{{ID: 1, TripID: tripID}}}, hub, 1)
	sub := subscribe(t, hub, tripID, 0)
	stop := worker.Start(t.Context())
	select {
	case <-sub.Updates():
	case <-time.After(5 * time.Second):
		t.Fatal("position was not delivered")
	}
	if err := stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}
