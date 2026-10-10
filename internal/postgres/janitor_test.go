package postgres_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/denagava/ledger/internal/domain"
	"github.com/denagava/ledger/internal/janitor"
	"github.com/denagava/ledger/internal/postgres"
)

func newJanitor(s *postgres.Store) *janitor.Janitor {
	return janitor.New(s, janitor.Config{
		Interval:          time.Hour,
		ProcessedTTL:      time.Hour,
		InProgressTimeout: time.Minute,
		OutboxMaxAttempts: maxAttempts,
	}, slog.New(slog.DiscardHandler))
}

func TestReconcileSeesAHealthyLedger(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

	report, err := s.Reconcile(context.Background(), maxAttempts)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Healthy() {
		t.Fatalf("healthy ledger reported as broken: %+v", report)
	}
	if report.OutboxPending != 1 {
		t.Errorf("outbox pending: got %d, want 1", report.OutboxPending)
	}
	if report.IdempotencyRows != 1 {
		t.Errorf("idempotency rows: got %d, want 1", report.IdempotencyRows)
	}
}

func TestReconcileDetectsDrift(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

	// entries are append-only, but the cached balance is not: this is exactly
	// the damage a missing UPDATE would do
	if _, err := pool.Exec(context.Background(),
		`UPDATE account_balances SET balance = balance + 7 WHERE account_id = $1`, a.String()); err != nil {
		t.Fatal(err)
	}

	report, err := s.Reconcile(context.Background(), maxAttempts)
	if err != nil {
		t.Fatal(err)
	}
	if report.Healthy() {
		t.Fatal("drift went unnoticed")
	}
	if report.DriftRows != 1 {
		t.Errorf("drift rows: got %d, want 1", report.DriftRows)
	}
	if report.TotalBalance != 7 {
		t.Errorf("total balance: got %d, want 7", report.TotalBalance)
	}
}

func TestJanitorSweepsAndPublishesTheReport(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

	// an expired key and a key whose owner died mid-request
	_, err := pool.Exec(context.Background(), `
		INSERT INTO idempotency_keys (endpoint, key, request_hash, status, response_code, completed_at, created_at, expires_at)
		VALUES ('CreateTransfer', 'expired', sha256('expired'::bytea), 'succeeded', 0, now(), now() - interval '2 days', now() - interval '1 day'),
		       ('CreateTransfer', 'stuck', sha256('stuck'::bytea), 'in_progress', NULL, NULL, now() - interval '1 hour', now() + interval '1 day')`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `
		INSERT INTO processed_events (consumer, event_id, processed_at)
		VALUES ('turnover', gen_random_uuid(), now() - interval '2 hours')`); err != nil {
		t.Fatal(err)
	}

	j := newJanitor(s)
	j.Once(context.Background())

	report := j.Latest()
	if report.CheckedAt.IsZero() {
		t.Fatal("janitor did not publish a report")
	}
	if !report.Healthy() {
		t.Errorf("healthy ledger reported as broken: %+v", report)
	}

	if n := scalar(t, `SELECT count(*) FROM idempotency_keys WHERE key = 'expired'`); n != 0 {
		t.Error("expired idempotency key survived")
	}
	if n := scalar(t, `SELECT count(*) FROM idempotency_keys WHERE key = 'stuck'`); n != 0 {
		t.Error("stuck in_progress key survived")
	}
	if n := scalar(t, `SELECT count(*) FROM processed_events`); n != 0 {
		t.Error("old processed_events row survived")
	}
	// the key of the real transfer must stay: it has not expired
	if n := scalar(t, `SELECT count(*) FROM idempotency_keys`); n != 1 {
		t.Errorf("%d idempotency rows left, want 1", n)
	}
}

func TestAdvisoryLockLetsOnlyOnePassRun(t *testing.T) {
	s := newStore(t, postgres.Locking)

	var (
		started = make(chan struct{})
		release = make(chan struct{})
		wg      sync.WaitGroup
		mu      sync.Mutex
		ran     int
		skipped int
	)

	wg.Add(2)
	go func() {
		defer wg.Done()
		ok, err := s.WithAdvisoryLock(context.Background(), postgres.JanitorLockKey, func(context.Context) error {
			close(started)
			<-release
			return nil
		})
		if err != nil {
			t.Error(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if ok {
			ran++
		} else {
			skipped++
		}
	}()

	<-started
	go func() {
		defer wg.Done()
		ok, err := s.WithAdvisoryLock(context.Background(), postgres.JanitorLockKey, func(context.Context) error {
			return nil
		})
		if err != nil {
			t.Error(err)
		}
		mu.Lock()
		defer mu.Unlock()
		if ok {
			ran++
		} else {
			skipped++
		}
	}()

	time.Sleep(200 * time.Millisecond)
	close(release)
	wg.Wait()

	if ran != 1 || skipped != 1 {
		t.Fatalf("ran %d, skipped %d, want 1 and 1", ran, skipped)
	}

	// the lock is released afterwards, so a later pass runs again
	ok, err := s.WithAdvisoryLock(context.Background(), postgres.JanitorLockKey, func(context.Context) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("the lock was not released")
	}
}
