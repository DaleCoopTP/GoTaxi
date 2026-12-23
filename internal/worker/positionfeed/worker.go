package positionfeed

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

type Config struct {
	PollInterval time.Duration
	BatchSize    int
}

type Worker struct {
	cfg         Config
	repo        repository
	subscribers subscribers
	logger      *slog.Logger
}

func New(cfg Config, repo repository, subscribers subscribers, logger *slog.Logger) (*Worker, error) {
	if cfg.PollInterval <= 0 || cfg.BatchSize <= 0 {
		return nil, fmt.Errorf("position feed poll interval and batch size must be positive")
	}
	return &Worker{cfg: cfg, repo: repo, subscribers: subscribers, logger: logger}, nil
}

func (w *Worker) Start(parent context.Context) func(context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.run(ctx)
	}()
	return func(ctx context.Context) error {
		cancel()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return fmt.Errorf("stop position feed: %w", ctx.Err())
		}
	}
}

func (w *Worker) run(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()
	failing := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		err := w.Poll(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil && !failing {
			w.logger.ErrorContext(ctx, "position feed poll failed", "error", err)
		}
		if err == nil && failing {
			w.logger.InfoContext(ctx, "position feed recovered")
		}
		failing = err != nil
	}
}

func (w *Worker) Poll(ctx context.Context) error {
	cursors := w.subscribers.Cursors()
	if len(cursors) == 0 {
		return nil
	}
	updates, err := w.repo.ListUpdates(ctx, cursors, w.cfg.BatchSize)
	if err != nil {
		return err
	}
	for _, update := range updates {
		for _, position := range update.Positions {
			w.subscribers.Publish(position)
		}
		if update.Completed && len(update.Positions) < w.cfg.BatchSize {
			w.subscribers.Finish(update.TripID)
		}
	}
	return nil
}
