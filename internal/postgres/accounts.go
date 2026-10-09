package postgres

import (
	"context"

	"github.com/denagava/ledger/internal/domain"
)

type NewAccount struct {
	ID            domain.AccountID
	OwnerID       string
	Kind          string
	AllowNegative bool
}

func (s *Store) CreateAccount(ctx context.Context, a NewAccount) error {
	_, err := s.pool.Exec(ctx,
		`INSERT INTO accounts (id, owner_id, kind, allow_negative) VALUES ($1, $2, $3::account_kind, $4)`,
		a.ID.String(), a.OwnerID, a.Kind, a.AllowNegative)
	return translate(err)
}

// OpenCurrency creates the balance row. Without it no entry can reference the
// pair, so opening is an explicit step rather than a side effect of a transfer.
func (s *Store) OpenCurrency(ctx context.Context, id domain.AccountID, currency domain.Currency) error {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO account_balances (account_id, currency, allow_negative)
		SELECT $1, $2, a.allow_negative FROM accounts a WHERE a.id = $1
		ON CONFLICT (account_id, currency) DO NOTHING`,
		id.String(), string(currency))
	if err != nil {
		return translate(err)
	}
	if tag.RowsAffected() == 0 {
		var exists bool
		if err := s.pool.QueryRow(ctx,
			`SELECT exists(SELECT 1 FROM account_balances WHERE account_id = $1 AND currency = $2)`,
			id.String(), string(currency),
		).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return domain.ErrAccountNotFound
		}
	}
	return nil
}
