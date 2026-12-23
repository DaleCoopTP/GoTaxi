package outbox_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/outbox"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/retry"
	worker "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/worker/outbox"
)

type directTx struct{}

func (directTx) Do(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

func newDrainWorker(t *testing.T, cfg worker.Config, repo *Mockrepository, publish func(context.Context, outbox.Event) error) *worker.Worker {
	t.Helper()
	logger, meter := slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test")
	policy, err := retry.New(retry.Config{
		MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: 2 * time.Second, Multiplier: 2, Jitter: 0.2,
	}, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	w, err := worker.New(cfg, directTx{}, repo, publish, policy, meter, logger)
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestOutboxDrainsBacklogWithinOneTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const total = 5000
		pending := make([]outbox.Event, total)
		for i := range pending {
			pending[i] = outbox.Event{ID: uuid.New(), AggregateID: uuid.New()}
		}
		var mu sync.Mutex
		published := make(map[uuid.UUID]int)
		repo := NewMockrepository(gomock.NewController(t))
		repo.EXPECT().LockReady(gomock.Any(), 100).DoAndReturn(func(_ context.Context, limit int) ([]outbox.Event, error) {
			return slices.Clone(pending[:min(limit, len(pending))]), nil
		}).AnyTimes()
		repo.EXPECT().MarkPublished(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, ids ...uuid.UUID) error {
			pending = pending[len(ids):]
			return nil
		}).AnyTimes()
		repo.EXPECT().Backlog(gomock.Any()).DoAndReturn(func(context.Context) (int64, float64, error) {
			return int64(len(pending)), 0, nil
		}).AnyTimes()
		w := newDrainWorker(t, worker.Config{PollInterval: time.Hour, BatchSize: 100, Concurrency: 100, PublishTimeout: time.Second},
			repo, func(_ context.Context, event outbox.Event) error {
				time.Sleep(10 * time.Millisecond)
				mu.Lock()
				defer mu.Unlock()
				published[event.ID]++
				return nil
			})
		stop := w.Start(t.Context())
		time.Sleep(time.Hour + 501*time.Millisecond)
		synctest.Wait()
		if len(pending) != 0 || len(published) != total {
			t.Errorf("after one tick: %d pending, %d published", len(pending), len(published))
		}
		for id, count := range published {
			if count != 1 {
				t.Errorf("event %s published %d times", id, count)
			}
		}
		if err := stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestOutboxWaitsForTickWhenWholeBatchFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		event := outbox.Event{ID: uuid.New()}
		repo := NewMockrepository(gomock.NewController(t))
		repo.EXPECT().LockReady(gomock.Any(), 10).Return([]outbox.Event{event}, nil).Times(2)
		repo.EXPECT().Reschedule(gomock.Any(), event.ID, "broker unavailable", gomock.Any()).Return(nil).Times(2)
		repo.EXPECT().Backlog(gomock.Any()).Return(int64(1), 1.0, nil).Times(2)
		w := newDrainWorker(t, worker.Config{PollInterval: time.Second, BatchSize: 10, Concurrency: 10, PublishTimeout: time.Second},
			repo, func(context.Context, outbox.Event) error { return errors.New("broker unavailable") })
		stop := w.Start(t.Context())
		time.Sleep(2500 * time.Millisecond)
		if err := stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestOutboxCleanupRunsPeriodicallyUntilNothingIsLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := NewMockrepository(gomock.NewController(t))
		gomock.InOrder(
			repo.EXPECT().DeletePublished(gomock.Any(), time.Hour, 1000).Return(int64(1000), nil).Times(2),
			repo.EXPECT().DeletePublished(gomock.Any(), time.Hour, 1000).Return(int64(1), nil),
			repo.EXPECT().DeletePublished(gomock.Any(), time.Hour, 1000).Return(int64(0), errors.New("database unavailable")),
			repo.EXPECT().DeletePublished(gomock.Any(), time.Hour, 1000).Return(int64(0), nil),
		)
		w := newDrainWorker(t, worker.Config{PollInterval: time.Hour, BatchSize: 10, PublishTimeout: time.Second, Retention: time.Hour},
			repo, func(context.Context, outbox.Event) error { return nil })
		stop := w.Start(t.Context())
		time.Sleep(3*time.Minute + time.Second)
		if err := stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
