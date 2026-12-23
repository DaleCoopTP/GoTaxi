//go:build integration

package integration_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/outbox"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/retry"
	outboxrepo "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/repository/outbox"
	outboxworker "github.com/DaleCoopTP/GoTaxi-HighLoad/internal/worker/outbox"
)

func TestOutboxDrainsBacklogWithoutLosingFailedEvents(t *testing.T) {
	repo, tx, pool := testOutbox(t)
	ctx := t.Context()
	const total = 5000
	if _, err := pool.Exec(ctx, `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, created_at)
		SELECT gen_random_uuid(), 'trip', md5((n % 2500)::text)::uuid, 'trip.completed', '{}', now() - INTERVAL '1 hour' + n * INTERVAL '1 millisecond'
		FROM generate_series(1, $1::int) n`, total); err != nil {
		t.Fatal(err)
	}
	logger, meter := slog.New(slog.DiscardHandler), noop.NewMeterProvider().Meter("test")
	policy, err := retry.New(retry.Config{
		MaxAttempts: 3, Initial: 10 * time.Millisecond, Max: 50 * time.Millisecond, Multiplier: 2, Jitter: 0.2,
	}, meter, logger)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var calls, failures int
	delivered := make(map[uuid.UUID]int)
	last := make(map[uuid.UUID]time.Time)
	w, err := outboxworker.New(outboxworker.Config{
		PollInterval: 2 * time.Second, BatchSize: 100, Concurrency: 100, PublishTimeout: time.Second,
	}, tx, repo, func(_ context.Context, event outbox.Event) error {
		time.Sleep(5 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls%50 == 0 {
			failures++
			return errors.New("broker unavailable")
		}
		if event.CreatedAt.Before(last[event.AggregateID]) {
			t.Errorf("event %s published after a later event of the same trip", event.ID)
		}
		last[event.AggregateID] = event.CreatedAt
		delivered[event.ID]++
		return nil
	}, policy, meter, logger)
	if err != nil {
		t.Fatal(err)
	}

	stop := w.Start(ctx)
	started := time.Now()
	for {
		pending, _, err := repo.Backlog(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			break
		}
		if time.Since(started) > 30*time.Second {
			t.Fatalf("%d events still pending after 30s", pending)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Logf("drained %d events in %s", total, time.Since(started))
	if err := stop(ctx); err != nil {
		t.Fatal(err)
	}
	if failures == 0 || len(delivered) != total {
		t.Fatalf("delivered %d of %d events with %d failures", len(delivered), total, failures)
	}
	for id, count := range delivered {
		if count != 1 {
			t.Errorf("event %s delivered %d times", id, count)
		}
	}
}

func TestOutboxDeletePublishedKeepsRecentAndPendingEvents(t *testing.T) {
	repo, tx, pool := testOutbox(t)
	ctx := t.Context()
	old, older, recent, pending := outboxEvent(uuid.New()), outboxEvent(uuid.New()), outboxEvent(uuid.New()), outboxEvent(uuid.New())
	if err := tx.Do(ctx, func(ctx context.Context) error {
		for _, event := range []outbox.Event{old, older, recent, pending} {
			if err := repo.Insert(ctx, event); err != nil {
				return err
			}
		}
		return repo.MarkPublished(ctx, old.ID, older.ID, recent.ID)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE outbox_events SET created_at = now() - INTERVAL '30 days',
		published_at = CASE id WHEN $1 THEN now() - INTERVAL '8 days' WHEN $2 THEN now() - INTERVAL '9 days' ELSE published_at END`,
		old.ID, older.ID); err != nil {
		t.Fatal(err)
	}

	assertDeleted(t, repo, 1)
	assertDeleted(t, repo, 1)
	assertDeleted(t, repo, 0)
	var left []uuid.UUID
	if err := pool.QueryRow(ctx, "SELECT array_agg(id) FROM outbox_events").Scan(&left); err != nil {
		t.Fatal(err)
	}
	if len(left) != 2 || (left[0] != recent.ID && left[1] != recent.ID) || (left[0] != pending.ID && left[1] != pending.ID) {
		t.Fatalf("left %v, want recent %s and pending %s", left, recent.ID, pending.ID)
	}
}

func assertDeleted(t *testing.T, repo *outboxrepo.Repository, want int64) {
	t.Helper()
	deleted, err := repo.DeletePublished(t.Context(), 7*24*time.Hour, 1)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != want {
		t.Fatalf("deleted %d events, want %d", deleted, want)
	}
}
