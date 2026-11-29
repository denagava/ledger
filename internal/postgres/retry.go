package postgres

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/denagava/ledger/internal/domain"
)

const (
	backoffBase = 2 * time.Millisecond
	backoffCap  = 50 * time.Millisecond
)

func (s *Store) withRetry(ctx context.Context, op string, fn func(attempt int) error) error {
	var err error

	for attempt := 1; attempt <= s.cfg.MaxAttempts; attempt++ {
		err = fn(attempt)
		if err == nil {
			if attempt > 1 {
				s.conflicts.retried(op, attempt)
			}
			return nil
		}
		if !retryable(err) {
			return err
		}
		if attempt == s.cfg.MaxAttempts {
			break
		}

		s.log.WarnContext(ctx, "retrying after conflict",
			"op", op, "attempt", attempt, "strategy", s.cfg.Strategy, "error", err)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff(attempt)):
		}
	}

	s.conflicts.retried(op, s.cfg.MaxAttempts)
	s.conflicts.exhausted(op)
	return fmt.Errorf("%w: %s gave up after %d attempts: %v",
		domain.ErrConflictRetriesExhausted, op, s.cfg.MaxAttempts, err)
}

// full jitter: every waiter picks a different delay, so the losers of a
// conflict do not collide again on the same millisecond
func backoff(attempt int) time.Duration {
	window := backoffBase << (attempt - 1)
	if window > backoffCap {
		window = backoffCap
	}
	return time.Duration(rand.Int64N(int64(window)) + 1)
}
