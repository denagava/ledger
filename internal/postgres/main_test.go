package postgres_test

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/denagava/ledger/internal/domain"
	"github.com/denagava/ledger/internal/postgres"
)

var (
	pool       *pgxpool.Pool
	strategies = []postgres.Strategy{postgres.Locking, postgres.Serializable, postgres.Optimistic}
	keySeq     atomic64
)

type atomic64 struct {
	mu sync.Mutex
	n  int64
}

func (a *atomic64) next() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.n++
	return a.n
}

func TestMain(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}

	ctx := context.Background()
	container, err := tcpostgres.Run(ctx, "postgres:17-alpine",
		tcpostgres.WithDatabase("ledger"),
		tcpostgres.WithUsername("ledger"),
		tcpostgres.WithPassword("ledger"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "start postgres: %v\n", err)
		os.Exit(1)
	}

	code := func() int {
		defer func() {
			if err := container.Terminate(ctx); err != nil {
				fmt.Fprintf(os.Stderr, "terminate: %v\n", err)
			}
		}()

		dsn, err := container.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			fmt.Fprintf(os.Stderr, "dsn: %v\n", err)
			return 1
		}
		if err := migrate(dsn); err != nil {
			fmt.Fprintf(os.Stderr, "migrate: %v\n", err)
			return 1
		}

		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pool config: %v\n", err)
			return 1
		}
		cfg.MaxConns = 12

		pool, err = pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pool: %v\n", err)
			return 1
		}
		defer pool.Close()

		return m.Run()
	}()

	os.Exit(code)
}

// the same goose that runs in production, so the tested schema cannot drift
func migrate(dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	goose.SetLogger(goose.NopLogger())
	if err := goose.SetDialect("postgres"); err != nil {
		return err
	}
	return goose.Up(db, "../../migrations")
}

func skipWithoutDocker(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("needs docker, skipped with -short")
	}
}

func newStore(t *testing.T, strategy postgres.Strategy) *postgres.Store {
	t.Helper()
	skipWithoutDocker(t)
	reset(t)

	return postgres.NewStore(pool, postgres.Config{
		Strategy:       strategy,
		MaxAttempts:    5,
		LockTimeout:    3 * time.Second,
		IdempotencyTTL: time.Hour,
	}, slog.New(slog.DiscardHandler))
}

func reset(t *testing.T) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`TRUNCATE entries, transactions, account_balances, accounts, idempotency_keys,
		          outbox, processed_events`)
	if err != nil {
		t.Fatal(err)
	}
}

func newAccount(t *testing.T, s *postgres.Store, allowNegative bool, currencies ...domain.Currency) domain.AccountID {
	t.Helper()

	id, err := domain.NewAccountID()
	if err != nil {
		t.Fatal(err)
	}
	kind := "asset"
	if allowNegative {
		kind = "equity"
	}
	if err := s.CreateAccount(context.Background(), postgres.NewAccount{
		ID:            id,
		OwnerID:       id.String(),
		Kind:          kind,
		AllowNegative: allowNegative,
	}); err != nil {
		t.Fatal(err)
	}
	for _, c := range currencies {
		if err := s.OpenCurrency(context.Background(), id, c); err != nil {
			t.Fatal(err)
		}
	}
	return id
}

func transfer(s *postgres.Store, from, to domain.AccountID, amount domain.Money, key string) (domain.TransferResult, error) {
	id, err := domain.NewTransactionID()
	if err != nil {
		return domain.TransferResult{}, err
	}
	return s.Transfer(context.Background(), domain.TransferCommand{
		TransactionID:  id,
		IdempotencyKey: key,
		From:           from,
		To:             to,
		Amount:         amount,
		At:             time.Now(),
	})
}

func mustTransfer(t *testing.T, s *postgres.Store, from, to domain.AccountID, amount domain.Money) domain.TransferResult {
	t.Helper()
	res, err := transfer(s, from, to, amount, fmt.Sprintf("key-%d", keySeq.next()))
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func balance(t *testing.T, s *postgres.Store, id domain.AccountID, currency domain.Currency) int64 {
	t.Helper()
	m, err := s.Balance(context.Background(), id, currency)
	if err != nil {
		t.Fatal(err)
	}
	return m.Amount
}

func scalar(t *testing.T, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// the three invariants the schema promises, checked against live data
func assertInvariants(t *testing.T) {
	t.Helper()

	if n := scalar(t, `SELECT count(*) FROM balance_drift`); n != 0 {
		t.Errorf("stored balances drifted from entries in %d rows", n)
	}
	if n := scalar(t, `SELECT count(*) FROM ledger_imbalance`); n != 0 {
		t.Errorf("ledger does not sum to zero in %d currencies", n)
	}
	if n := scalar(t, `SELECT coalesce(sum(balance), 0) FROM account_balances`); n != 0 {
		t.Errorf("sum of all balances is %d, want 0", n)
	}
	if n := scalar(t, `SELECT count(*) FROM account_balances WHERE balance < 0 AND NOT allow_negative`); n != 0 {
		t.Errorf("%d accounts went negative without permission", n)
	}
}
