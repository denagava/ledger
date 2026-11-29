package janitor

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/denagava/ledger/internal/postgres"
)

type Store interface {
	Reconcile(ctx context.Context, maxAttempts int) (postgres.Report, error)
	DeleteExpiredIdempotencyKeys(ctx context.Context) (int64, error)
	ExpireStuckIdempotencyKeys(ctx context.Context, olderThan time.Duration) (int64, error)
	DeleteProcessedBefore(ctx context.Context, cutoff time.Time) (int64, error)
	WithAdvisoryLock(ctx context.Context, key int64, fn func(context.Context) error) (bool, error)
}

type Config struct {
	Interval          time.Duration
	ProcessedTTL      time.Duration
	InProgressTimeout time.Duration
	OutboxMaxAttempts int
}

func (c Config) withDefaults() Config {
	if c.Interval <= 0 {
		c.Interval = 5 * time.Minute
	}
	if c.ProcessedTTL <= 0 {
		c.ProcessedTTL = 7 * 24 * time.Hour
	}
	if c.InProgressTimeout <= 0 {
		c.InProgressTimeout = 10 * time.Minute
	}
	if c.OutboxMaxAttempts < 1 {
		c.OutboxMaxAttempts = 10
	}
	return c
}

type Janitor struct {
	store Store
	cfg   Config
	log   *slog.Logger

	latest atomic.Pointer[postgres.Report]
	runs   atomic.Int64
	skips  atomic.Int64
}

func New(store Store, cfg Config, log *slog.Logger) *Janitor {
	return &Janitor{store: store, cfg: cfg.withDefaults(), log: log}
}

// Latest is what the last reconciliation saw. Metrics read it instead of
// querying the database on every scrape.
func (j *Janitor) Latest() postgres.Report {
	if r := j.latest.Load(); r != nil {
		return *r
	}
	return postgres.Report{}
}

func (j *Janitor) Run(ctx context.Context) {
	tick := time.NewTicker(j.cfg.Interval)
	defer tick.Stop()

	j.log.Info("janitor started",
		"interval", j.cfg.Interval, "processed_ttl", j.cfg.ProcessedTTL,
		"in_progress_timeout", j.cfg.InProgressTimeout)

	j.Once(ctx)
	for {
		select {
		case <-ctx.Done():
			j.log.Info("janitor stopped", "runs", j.runs.Load(), "skipped", j.skips.Load())
			return
		case <-tick.C:
			j.Once(ctx)
		}
	}
}

func (j *Janitor) Once(ctx context.Context) {
	ran, err := j.store.WithAdvisoryLock(ctx, postgres.JanitorLockKey, j.sweep)
	switch {
	case err != nil:
		// a pass cut short by shutdown is not a failure
		if ctx.Err() == nil {
			j.log.Error("janitor pass failed", "error", err)
		}
	case !ran:
		j.skips.Add(1)
	default:
		j.runs.Add(1)
	}
}

func (j *Janitor) sweep(ctx context.Context) error {
	expired, err := j.store.DeleteExpiredIdempotencyKeys(ctx)
	if err != nil {
		return err
	}
	stuck, err := j.store.ExpireStuckIdempotencyKeys(ctx, j.cfg.InProgressTimeout)
	if err != nil {
		return err
	}
	processed, err := j.store.DeleteProcessedBefore(ctx, time.Now().Add(-j.cfg.ProcessedTTL))
	if err != nil {
		return err
	}

	report, err := j.store.Reconcile(ctx, j.cfg.OutboxMaxAttempts)
	if err != nil {
		return err
	}
	j.latest.Store(&report)

	if expired+stuck+processed > 0 {
		j.log.Info("janitor swept",
			"idempotency_expired", expired, "idempotency_stuck", stuck,
			"processed_events", processed)
	}
	if stuck > 0 {
		// with one transaction per request this cannot happen on its own
		j.log.Error("idempotency keys were left in progress", "count", stuck)
	}
	if !report.Healthy() {
		j.log.Error("ledger reconciliation failed",
			"balance_drift_rows", report.DriftRows,
			"imbalanced_currencies", report.ImbalanceRows,
			"sum_of_balances", report.TotalBalance)
	}
	if report.OutboxStuck > 0 {
		j.log.Error("outbox rows past max attempts", "count", report.OutboxStuck)
	}
	return nil
}
