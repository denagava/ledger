package postgres

import (
	"errors"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/denagava/ledger/internal/domain"
)

const (
	codeSerializationFailure = "40001"
	codeDeadlockDetected     = "40P01"
	codeLockNotAvailable     = "55P03"
	codeUniqueViolation      = "23505"
	codeCheckViolation       = "23514"
	codeForeignKeyViolation  = "23503"
)

const overdraftConstraint = "account_balances_no_overdraft"

// errVersionConflict is the optimistic strategy losing a race: the balance row
// moved between the read and the conditional update.
var errVersionConflict = errors.New("balance version conflict")

func pgError(err error) *pgconn.PgError {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr
	}
	return nil
}

func retryable(err error) bool {
	if errors.Is(err, errVersionConflict) {
		return true
	}
	pgErr := pgError(err)
	if pgErr == nil {
		return false
	}
	switch pgErr.Code {
	case codeSerializationFailure, codeDeadlockDetected:
		return true
	default:
		return false
	}
}

// translate maps the constraints that can still fire after the in-process
// checks. Reaching them means a check was wrong, so the caller logs as well.
func translate(err error) error {
	pgErr := pgError(err)
	if pgErr == nil {
		return err
	}
	switch {
	case pgErr.Code == codeCheckViolation && pgErr.ConstraintName == overdraftConstraint:
		return domain.ErrInsufficientFunds
	case pgErr.Code == codeForeignKeyViolation && pgErr.TableName == "entries":
		return domain.ErrCurrencyNotOpen
	case pgErr.Code == codeUniqueViolation && pgErr.TableName == "transactions":
		return domain.ErrDuplicateTransaction
	default:
		return err
	}
}
