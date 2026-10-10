package postgres

import (
	"context"
	"time"
)

// JanitorLockKey is the advisory lock the cleanup loop takes, so N replicas of
// the service do not run the same DELETE at the same time.
const JanitorLockKey int64 = 0x6c656467 // "ledg"

// Report is what a reconciliation pass found. Every number except the counts
// of rows must be zero on a healthy ledger.
type Report struct {
	DriftRows       int64
	ImbalanceRows   int64
	TotalBalance    int64
	OutboxPending   int64
	OutboxStuck     int64
	IdempotencyRows int64
	ProcessedRows   int64
	CheckedAt       time.Time
}

func (r Report) Healthy() bool {
	return r.DriftRows == 0 && r.ImbalanceRows == 0 && r.TotalBalance == 0
}

func (s *Store) Reconcile(ctx context.Context, maxAttempts int) (Report, error) {
	var r Report
	err := s.pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM balance_drift),
		       (SELECT count(*) FROM ledger_imbalance),
		       (SELECT coalesce(sum(balance), 0) FROM account_balances),
		       (SELECT count(*) FROM outbox WHERE published_at IS NULL AND attempts < $1),
		       (SELECT count(*) FROM outbox WHERE published_at IS NULL AND attempts >= $1),
		       (SELECT count(*) FROM idempotency_keys),
		       (SELECT count(*) FROM processed_events)`, maxAttempts,
	).Scan(&r.DriftRows, &r.ImbalanceRows, &r.TotalBalance,
		&r.OutboxPending, &r.OutboxStuck, &r.IdempotencyRows, &r.ProcessedRows)
	if err != nil {
		return Report{}, err
	}
	r.CheckedAt = time.Now()
	return r, nil
}

func (s *Store) DeleteExpiredIdempotencyKeys(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM idempotency_keys WHERE expires_at < now()`)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// ExpireStuckIdempotencyKeys clears rows whose owner died mid-request. With a
// single transaction per request this should never fire; it exists because a
// row that stays in_progress blocks its key forever.
func (s *Store) ExpireStuckIdempotencyKeys(ctx context.Context, olderThan time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM idempotency_keys
		 WHERE status = $1 AND created_at < now() - make_interval(secs => $2)`,
		statusInProgress, olderThan.Seconds())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// WithAdvisoryLock runs fn only if no other process holds the lock. It reports
// whether fn ran at all.
func (s *Store) WithAdvisoryLock(ctx context.Context, key int64, fn func(context.Context) error) (bool, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Release()

	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, key).Scan(&locked); err != nil {
		return false, err
	}
	if !locked {
		return false, nil
	}
	defer func() {
		unlock, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(unlock, `SELECT pg_advisory_unlock($1)`, key)
	}()

	return true, fn(ctx)
}
