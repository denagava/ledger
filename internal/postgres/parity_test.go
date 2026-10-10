package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/denagava/ledger/internal/domain"
	"github.com/denagava/ledger/internal/postgres"
)

// The balanced-transaction invariant is written twice: once in the domain and
// once as a trigger. These cases drive both and require the domain to be at
// least as strict, so a bug in the service never reaches a COMMIT the database
// would have rejected.
//
// Only structural cases are covered. The database also enforces referential
// rules (the account exists, the currency is open) that the domain cannot see,
// and those are listed as known asymmetries below.
func TestDomainAndDatabaseAgreeOnStructure(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	b := newAccount(t, s, false, rub)
	if err := s.OpenCurrency(context.Background(), a, "USD"); err != nil {
		t.Fatal(err)
	}
	mustTransfer(t, s, funding, a, domain.Money{Amount: 10000, Currency: rub})

	money := func(units int64, currency domain.Currency) domain.Money {
		return domain.Money{Amount: units, Currency: currency}
	}

	tests := []struct {
		name          string
		legs          []domain.Leg
		domainRejects bool
		dbRejects     bool
	}{
		{
			name:          "balanced transfer",
			legs:          []domain.Leg{{AccountID: b, Direction: domain.Debit, Amount: money(100, rub)}, {AccountID: a, Direction: domain.Credit, Amount: money(100, rub)}},
			domainRejects: false,
			dbRejects:     false,
		},
		{
			name:          "single entry",
			legs:          []domain.Leg{{AccountID: b, Direction: domain.Debit, Amount: money(100, rub)}},
			domainRejects: true,
			dbRejects:     true,
		},
		{
			name:          "off by one",
			legs:          []domain.Leg{{AccountID: b, Direction: domain.Debit, Amount: money(100, rub)}, {AccountID: a, Direction: domain.Credit, Amount: money(99, rub)}},
			domainRejects: true,
			dbRejects:     true,
		},
		{
			name:          "same direction on both legs",
			legs:          []domain.Leg{{AccountID: b, Direction: domain.Debit, Amount: money(100, rub)}, {AccountID: a, Direction: domain.Debit, Amount: money(100, rub)}},
			domainRejects: true,
			dbRejects:     true,
		},
		{
			name:          "cross currency",
			legs:          []domain.Leg{{AccountID: a, Direction: domain.Debit, Amount: money(100, "USD")}, {AccountID: a, Direction: domain.Credit, Amount: money(100, rub)}},
			domainRejects: true,
			dbRejects:     true,
		},
		{
			name:          "zero amount",
			legs:          []domain.Leg{{AccountID: b, Direction: domain.Debit, Amount: money(0, rub)}, {AccountID: a, Direction: domain.Credit, Amount: money(0, rub)}},
			domainRejects: true,
			dbRejects:     true,
		},
		{
			name:          "negative amount",
			legs:          []domain.Leg{{AccountID: b, Direction: domain.Debit, Amount: money(-5, rub)}, {AccountID: a, Direction: domain.Credit, Amount: money(-5, rub)}},
			domainRejects: true,
			dbRejects:     true,
		},
		{
			// the domain is stricter here on purpose: this nets to nothing
			name:          "one account on both sides",
			legs:          []domain.Leg{{AccountID: a, Direction: domain.Debit, Amount: money(100, rub)}, {AccountID: a, Direction: domain.Credit, Amount: money(100, rub)}},
			domainRejects: true,
			dbRejects:     false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			id, err := domain.NewTransactionID()
			if err != nil {
				t.Fatal(err)
			}

			_, domainErr := domain.NewTransaction(id, domain.KindTransfer, tc.name, time.Now(), tc.legs)
			if got := domainErr != nil; got != tc.domainRejects {
				t.Errorf("domain rejected = %v, want %v (err: %v)", got, tc.domainRejects, domainErr)
			}

			dbErr := insertRaw(context.Background(), id, tc.name, tc.legs)
			if got := dbErr != nil; got != tc.dbRejects {
				t.Errorf("database rejected = %v, want %v (err: %v)", got, tc.dbRejects, dbErr)
			}

			// the rule that matters: the database must never be the only one
			// saying no
			if dbErr != nil && domainErr == nil {
				t.Fatalf("database rejected what the domain accepted: %v", dbErr)
			}
		})
	}
}

// insertRaw bypasses the domain completely: this is what a migration script or
// a second service would do.
func insertRaw(ctx context.Context, id domain.TransactionID, ref string, legs []domain.Leg) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx,
		`INSERT INTO transactions (id, kind, reference) VALUES ($1, 'transfer', $2)`,
		id.String(), ref); err != nil {
		return err
	}

	for i, leg := range legs {
		direction := "debit"
		if leg.Direction == domain.Credit {
			direction = "credit"
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO entries (transaction_id, seq, account_id, currency, direction, amount)
			VALUES ($1, $2, $3, $4, $5::entry_direction, $6)`,
			id.String(), i+1, leg.AccountID.String(), string(leg.Amount.Currency),
			direction, leg.Amount.Amount); err != nil {
			return err
		}
	}

	// the balanced check is deferred, so it fires here
	return tx.Commit(ctx)
}

// Known asymmetries: the database rejects these and the domain cannot, because
// the domain does not know which accounts exist. The service covers them with
// its own lookups, see TestUnknownAccountAndClosedCurrency.
func TestReferentialRulesAreDatabaseOnly(t *testing.T) {
	s := newStore(t, postgres.Locking)
	a := newAccount(t, s, false, rub)

	missing, err := domain.NewAccountID()
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		legs []domain.Leg
	}{
		{"unknown account", []domain.Leg{
			{AccountID: missing, Direction: domain.Debit, Amount: domain.Money{Amount: 10, Currency: rub}},
			{AccountID: a, Direction: domain.Credit, Amount: domain.Money{Amount: 10, Currency: rub}},
		}},
		{"currency not open", []domain.Leg{
			{AccountID: a, Direction: domain.Debit, Amount: domain.Money{Amount: 10, Currency: "EUR"}},
			{AccountID: a, Direction: domain.Credit, Amount: domain.Money{Amount: 10, Currency: "EUR"}},
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id, err := domain.NewTransactionID()
			if err != nil {
				t.Fatal(err)
			}
			if err := insertRaw(context.Background(), id, tc.name, tc.legs); err == nil {
				t.Fatal("the database accepted a dangling reference")
			}
		})
	}

}
