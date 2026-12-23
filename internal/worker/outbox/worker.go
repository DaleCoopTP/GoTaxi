package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"

	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/domain/outbox"
	"github.com/DaleCoopTP/GoTaxi-HighLoad/internal/infra/retry"
)

const (
	cleanupInterval  = time.Minute
	cleanupBatchSize = 1000
)

type Config struct {
	PollInterval   time.Duration
	BatchSize      int
	Concurrency    int
	PublishTimeout time.Duration
	Retention      time.Duration
}

type Worker struct {
	cfg     Config
	tx      txManager
	repo    repository
	publish func(context.Context, outbox.Event) error
	policy  retry.Policy
	metrics measurements
	logger  *slog.Logger
}

func New(cfg Config, tx txManager, repo repository, publish func(context.Context, outbox.Event) error,
	policy retry.Policy, meter metric.Meter, logger *slog.Logger,
) (*Worker, error) {
	if cfg.PollInterval <= 0 || cfg.BatchSize <= 0 || cfg.PublishTimeout <= 0 {
		return nil, fmt.Errorf("outbox poll interval, batch size and publish timeout must be positive")
	}
	if cfg.Concurrency < 0 || cfg.Retention < 0 {
		return nil, fmt.Errorf("outbox concurrency and retention must not be negative")
	}
	metrics, err := newMeasurements(meter)
	if err != nil {
		return nil, err
	}
	return &Worker{cfg: cfg, tx: tx, repo: repo, publish: publish, policy: policy, metrics: metrics, logger: logger}, nil
}

func (w *Worker) Start(parent context.Context) func(context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.logger.InfoContext(ctx, "outbox publisher started")
		defer w.logger.InfoContext(ctx, "outbox publisher stopped")
		var loops sync.WaitGroup
		loops.Go(func() { w.every(ctx, w.cfg.PollInterval, "outbox poll failed", w.Drain) })
		if w.cfg.Retention > 0 {
			loops.Go(func() { w.every(ctx, cleanupInterval, "outbox cleanup failed", w.Cleanup) })
		}
		loops.Wait()
	}()
	return func(ctx context.Context) error {
		cancel()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return fmt.Errorf("stop outbox worker: %w", ctx.Err())
		}
	}
}

func (w *Worker) every(ctx context.Context, interval time.Duration, failure string, run func(context.Context) error) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := run(ctx); err != nil && ctx.Err() == nil {
				w.logger.ErrorContext(ctx, failure, "error", err)
			}
		}
	}
}

func (w *Worker) Drain(ctx context.Context) error {
	reported := time.Now()
	for {
		counts, err := w.publishBatch(ctx)
		if err != nil || counts.ok == 0 {
			return errors.Join(err, w.reportBacklog(ctx))
		}
		if time.Since(reported) >= w.cfg.PollInterval {
			if err := w.reportBacklog(ctx); err != nil {
				return err
			}
			reported = time.Now()
		}
	}
}

func (w *Worker) PublishBatch(ctx context.Context) error {
	_, err := w.publishBatch(ctx)
	return errors.Join(err, w.reportBacklog(ctx))
}

func (w *Worker) Cleanup(ctx context.Context) error {
	for {
		deleted, err := w.repo.DeletePublished(ctx, w.cfg.Retention, cleanupBatchSize)
		if err != nil {
			return err
		}
		if deleted < cleanupBatchSize {
			return nil
		}
	}
}

func (w *Worker) publishBatch(ctx context.Context) (batchCounts, error) {
	var counts batchCounts
	err := w.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		counts, err = w.publishLocked(ctx)
		return err
	})
	if err != nil {
		return batchCounts{}, err
	}
	w.metrics.recordResults(ctx, counts)
	return counts, nil
}

func (w *Worker) reportBacklog(ctx context.Context) error {
	if ctx.Err() != nil {
		return nil
	}
	pending, age, err := w.repo.Backlog(ctx)
	if err != nil {
		return err
	}
	w.metrics.recordBacklog(ctx, pending, age)
	return nil
}

type batchCounts struct {
	ok, failed int64
}

func (w *Worker) publishLocked(ctx context.Context) (batchCounts, error) {
	var counts batchCounts
	events, err := w.repo.LockReady(ctx, w.cfg.BatchSize)
	if err != nil || len(events) == 0 {
		return counts, err
	}
	budget := w.cfg.PublishTimeout
	if deadline, ok := ctx.Deadline(); ok {
		budget = min(budget, time.Until(deadline)/2)
	}
	publishCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	results := w.publishConcurrently(publishCtx, events)
	if ctx.Err() != nil {
		return counts, ctx.Err()
	}

	published := make([]uuid.UUID, 0, len(events))
	for i, result := range results {
		if result.attempted && result.err == nil {
			published = append(published, events[i].ID)
		}
	}
	if len(published) > 0 {
		if err := w.repo.MarkPublished(ctx, published...); err != nil {
			return counts, err
		}
		counts.ok = int64(len(published))
	}

	for i, result := range results {
		if result.err == nil {
			continue
		}
		event := events[i]
		delay := w.policy.Delay(event.Attempts)
		if err := w.repo.Reschedule(ctx, event.ID, result.err.Error(), delay); err != nil {
			return counts, err
		}
		counts.failed++
		w.logger.WarnContext(ctx, "outbox event publication failed",
			"event_id", event.ID, "event_type", event.Type, "next_attempt_in", delay.String(), "error", result.err)
	}
	return counts, ctx.Err()
}

type publishResult struct {
	attempted bool
	err       error
}

func (w *Worker) publishConcurrently(ctx context.Context, events []outbox.Event) []publishResult {
	results := make([]publishResult, len(events))
	var next atomic.Int64
	var publishers sync.WaitGroup
	for range min(max(1, w.cfg.Concurrency), len(events)) {
		publishers.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(events) {
					return
				}
				event := events[i]
				results[i].attempted = true
				results[i].err = w.policy.Attempt(ctx, "kafka.outbox", event.Attempts+1, func(ctx context.Context) error {
					return w.publish(ctx, event)
				})
			}
		})
	}
	publishers.Wait()
	return results
}
