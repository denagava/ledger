package postgres

import (
	"context"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/denagava/ledger/internal/domain"
)

// CheckCurrencies fails startup when the currencies table and the exponents
// compiled into the service disagree. The code may know more currencies than
// the table holds; the reverse would mean money formatted with the wrong scale.
func CheckCurrencies(ctx context.Context, pool *pgxpool.Pool) error {
	rows, err := pool.Query(ctx, `SELECT code, exponent FROM currencies ORDER BY code`)
	if err != nil {
		return err
	}
	defer rows.Close()

	known := domain.KnownCurrencies()
	var problems []string

	for rows.Next() {
		var (
			code     string
			exponent int32
		)
		if err := rows.Scan(&code, &exponent); err != nil {
			return err
		}
		want, ok := known[domain.Currency(code)]
		switch {
		case !ok:
			problems = append(problems, fmt.Sprintf("%s is in the database but unknown to the service", code))
		case want != exponent:
			problems = append(problems, fmt.Sprintf("%s has exponent %d in the database and %d in the service", code, exponent, want))
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}

	if len(problems) > 0 {
		sort.Strings(problems)
		return fmt.Errorf("currency registry mismatch: %v", problems)
	}
	return nil
}
