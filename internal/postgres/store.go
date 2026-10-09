package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/denagava/ledger/internal/domain"
)

type Strategy string

const (
	// Locking takes row locks on the balances up front, in a fixed order.
	Locking Strategy = "locking"
	// Serializable lets Postgres detect the conflict and aborts the loser.
	Serializable Strategy = "serializable"
	// Optimistic reads the version, then writes only if it has not moved.
	Optimistic Strategy = "optimistic"
)

func ParseStrategy(s string) (Strategy, error) {
	switch Strategy(s) {
	case Locking, Serializable, Optimistic:
		return Strategy(s), nil
	default:
		return "", fmt.Errorf("unknown strategy %q", s)
	}
}

type Config struct {
	Strategy       Strategy
	MaxAttempts    int
	LockTimeout    time.Duration
	IdempotencyTTL time.Duration
}

func (c Config) withDefaults() Config {
	if c.Strategy == "" {
		c.Strategy = Locking
	}
	if c.MaxAttempts < 1 {
		c.MaxAttempts = 5
	}
	if c.LockTimeout <= 0 {
		c.LockTimeout = 3 * time.Second
	}
	if c.IdempotencyTTL <= 0 {
		c.IdempotencyTTL = 24 * time.Hour
	}
	return c
}

type Store struct {
	pool      *pgxpool.Pool
	cfg       Config
	log       *slog.Logger
	conflicts *conflictStats
}

func NewStore(pool *pgxpool.Pool, cfg Config, log *slog.Logger) *Store {
	return &Store{
		pool:      pool,
		cfg:       cfg.withDefaults(),
		log:       log,
		conflicts: &conflictStats{},
	}
}

func (s *Store) Strategy() Strategy { return s.cfg.Strategy }

type conflictStats struct {
	retries   atomic.Int64
	conflicts atomic.Int64
	exhausts  atomic.Int64
}

func (c *conflictStats) retried(_ string, attempts int) {
	c.conflicts.Add(1)
	c.retries.Add(int64(attempts - 1))
}

func (c *conflictStats) exhausted(_ string) { c.exhausts.Add(1) }

type Stats struct {
	ConflictedOperations int64
	Retries              int64
	Exhausted            int64
}

func (s *Store) Stats() Stats {
	return Stats{
		ConflictedOperations: s.conflicts.conflicts.Load(),
		Retries:              s.conflicts.retries.Load(),
		Exhausted:            s.conflicts.exhausts.Load(),
	}
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (s *Store) Balance(ctx context.Context, id domain.AccountID, currency domain.Currency) (domain.Money, error) {
	var balance int64
	err := s.pool.QueryRow(ctx,
		`SELECT balance FROM account_balances WHERE account_id = $1 AND currency = $2`,
		id.String(), string(currency),
	).Scan(&balance)

	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return domain.Money{}, classifyMissingBalance(ctx, s.pool, id)
	case err != nil:
		return domain.Money{}, err
	}
	return domain.Money{Amount: balance, Currency: currency}, nil
}

func (s *Store) Transaction(ctx context.Context, id domain.TransactionID) (*domain.Transaction, error) {
	return loadTransaction(ctx, s.pool, id)
}

func (s *Store) Entries(ctx context.Context, q domain.EntryQuery) (domain.EntryPage, error) {
	limit := q.Limit
	if limit < 1 {
		limit = domain.DefaultEntryPageSize
	}

	var currency *string
	if q.Currency != "" {
		c := string(q.Currency)
		currency = &c
	}
	var before *int64
	if q.BeforeID > 0 {
		before = &q.BeforeID
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, transaction_id, seq, account_id, currency, direction, amount, created_at
		  FROM entries
		 WHERE account_id = $1
		   AND ($2::text IS NULL OR currency = $2)
		   AND ($3::bigint IS NULL OR id < $3)
		 ORDER BY id DESC
		 LIMIT $4`,
		q.AccountID.String(), currency, before, limit+1)
	if err != nil {
		return domain.EntryPage{}, err
	}
	defer rows.Close()

	page := domain.EntryPage{Entries: make([]domain.AccountEntry, 0, limit)}
	for rows.Next() {
		var (
			entry     domain.AccountEntry
			txID      string
			accountID string
			currency  string
			direction string
			amount    int64
		)
		if err := rows.Scan(&entry.ID, &txID, &entry.Seq, &accountID, &currency, &direction, &amount, &entry.CreatedAt); err != nil {
			return domain.EntryPage{}, err
		}
		if entry.TransactionID, err = domain.ParseTransactionID(txID); err != nil {
			return domain.EntryPage{}, err
		}
		if entry.AccountID, err = domain.ParseAccountID(accountID); err != nil {
			return domain.EntryPage{}, err
		}
		if entry.Direction, err = domain.ParseDirection(direction); err != nil {
			return domain.EntryPage{}, err
		}
		entry.Amount = domain.Money{Amount: amount, Currency: domain.Currency(currency)}

		if len(page.Entries) == limit {
			page.HasMore = true
			break
		}
		page.Entries = append(page.Entries, entry)
	}
	if err := rows.Err(); err != nil {
		return domain.EntryPage{}, err
	}
	return page, nil
}

func loadTransaction(ctx context.Context, q querier, id domain.TransactionID) (*domain.Transaction, error) {
	var (
		kind      string
		reference *string
		createdAt time.Time
	)
	err := q.QueryRow(ctx,
		`SELECT kind, reference, created_at FROM transactions WHERE id = $1`, id.String(),
	).Scan(&kind, &reference, &createdAt)

	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil, domain.ErrTransactionNotFound
	case err != nil:
		return nil, err
	}

	rows, err := q.Query(ctx, `
		SELECT seq, account_id, currency, direction, amount
		  FROM entries
		 WHERE transaction_id = $1
		 ORDER BY seq`, id.String())
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []domain.Entry
	for rows.Next() {
		var (
			entry     domain.Entry
			accountID string
			currency  string
			direction string
			amount    int64
		)
		if err := rows.Scan(&entry.Seq, &accountID, &currency, &direction, &amount); err != nil {
			return nil, err
		}
		if entry.AccountID, err = domain.ParseAccountID(accountID); err != nil {
			return nil, err
		}
		if entry.Direction, err = domain.ParseDirection(direction); err != nil {
			return nil, err
		}
		entry.Amount = domain.Money{Amount: amount, Currency: domain.Currency(currency)}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	t := &domain.Transaction{
		ID:        id,
		Kind:      domain.Kind(kind),
		CreatedAt: createdAt,
		Entries:   entries,
	}
	if reference != nil {
		t.Reference = *reference
	}
	return t, nil
}

func classifyMissingBalance(ctx context.Context, q querier, id domain.AccountID) error {
	var exists bool
	if err := q.QueryRow(ctx,
		`SELECT exists(SELECT 1 FROM accounts WHERE id = $1)`, id.String(),
	).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return domain.ErrAccountNotFound
	}
	return domain.ErrCurrencyNotOpen
}
