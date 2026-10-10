package outbox

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"
)

type Dispatcher struct {
	store Store
	pub   Publisher
	cfg   Config
	log   *slog.Logger

	published atomic.Int64
	failures  atomic.Int64
	cleaned   atomic.Int64
}

func NewDispatcher(store Store, pub Publisher, cfg Config, log *slog.Logger) *Dispatcher {
	return &Dispatcher{store: store, pub: pub, cfg: cfg.withDefaults(), log: log}
}

type Stats struct {
	Published int64
	Failures  int64
	Cleaned   int64
}

func (d *Dispatcher) Stats() Stats {
	return Stats{
		Published: d.published.Load(),
		Failures:  d.failures.Load(),
		Cleaned:   d.cleaned.Load(),
	}
}

// Once drains one batch. It returns the number of published messages, so the
// caller can keep going while batches come back full instead of sleeping.
func (d *Dispatcher) Once(ctx context.Context) (int, error) {
	n, err := d.store.Dispatch(ctx, d.cfg.BatchSize, d.cfg.MaxAttempts, d.pub.Publish)
	switch {
	case err != nil:
		d.failures.Add(1)
		return n, err
	case n > 0:
		d.published.Add(int64(n))
	}
	return n, nil
}

func (d *Dispatcher) Run(ctx context.Context) {
	tick := time.NewTicker(d.cfg.Interval)
	defer tick.Stop()

	cleanup := time.NewTicker(d.cfg.CleanupEvery)
	defer cleanup.Stop()

	d.log.Info("outbox dispatcher started",
		"interval", d.cfg.Interval, "batch", d.cfg.BatchSize,
		"max_attempts", d.cfg.MaxAttempts, "retention", d.cfg.Retention)

	for {
		select {
		case <-ctx.Done():
			d.log.Info("outbox dispatcher stopped", "stats", d.Stats())
			return
		case <-cleanup.C:
			d.runCleanup(ctx)
		case <-tick.C:
			d.drain(ctx)
		}
	}
}

func (d *Dispatcher) drain(ctx context.Context) {
	for {
		n, err := d.Once(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return
			}
			d.log.Error("outbox batch failed", "error", err)
			return
		}
		// a short batch means the queue is drained for now
		if n < d.cfg.BatchSize {
			return
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func (d *Dispatcher) runCleanup(ctx context.Context) {
	removed, err := d.store.DeletePublishedBefore(ctx, time.Now().Add(-d.cfg.Retention))
	if err != nil {
		d.log.Error("outbox cleanup failed", "error", err)
		return
	}
	if removed > 0 {
		d.cleaned.Add(removed)
		d.log.Info("outbox cleanup", "removed", removed)
	}

	pending, stuck, err := d.store.OutboxBacklog(ctx, d.cfg.MaxAttempts)
	if err != nil {
		d.log.Error("outbox backlog check failed", "error", err)
		return
	}
	if stuck > 0 {
		// these rows are skipped by Dispatch, so they will never leave on their own
		d.log.Error("outbox has rows past max_attempts", "stuck", stuck, "pending", pending)
	}
}
