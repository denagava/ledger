package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/denagava/ledger/internal/domain"
)

const (
	idempotencyEndpoint = "CreateTransfer"

	statusInProgress = "in_progress"
	statusSucceeded  = "succeeded"
	statusFailed     = "failed"

	responseOK     = 0
	responseFailed = 1
)

// Only deterministic business rejections are persisted. An infrastructure
// error must leave no trace, so that a retry with the same key can still win.
var recordableFailures = []struct {
	reason string
	err    error
}{
	{"insufficient_funds", domain.ErrInsufficientFunds},
	{"currency_not_open", domain.ErrCurrencyNotOpen},
	{"account_not_found", domain.ErrAccountNotFound},
	{"amount_overflow", domain.ErrOverflow},
}

type failureBody struct {
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

func recordableReason(err error) (string, bool) {
	for _, f := range recordableFailures {
		if errors.Is(err, f.err) {
			return f.reason, true
		}
	}
	return "", false
}

// storedFailure replays a recorded rejection with the message of the first
// response, so a retry gets the same answer word for word.
type storedFailure struct {
	err     error
	message string
}

func (f storedFailure) Error() string { return f.message }
func (f storedFailure) Unwrap() error { return f.err }

func decodeFailure(body []byte) error {
	var parsed failureBody
	if err := json.Unmarshal(body, &parsed); err != nil {
		return fmt.Errorf("stored failure is unreadable: %w", err)
	}
	for _, f := range recordableFailures {
		if f.reason != parsed.Reason {
			continue
		}
		if parsed.Message == "" {
			return f.err
		}
		return storedFailure{err: f.err, message: parsed.Message}
	}
	return fmt.Errorf("stored failure has an unknown reason %q", parsed.Reason)
}

type claim struct {
	fresh         bool
	transactionID domain.TransactionID
	failure       error
}

func (s *Store) claimKey(ctx context.Context, tx pgx.Tx, cmd domain.TransferCommand) (claim, error) {
	hash := cmd.Hash()

	tag, err := tx.Exec(ctx, `
		INSERT INTO idempotency_keys (endpoint, key, request_hash, status, expires_at)
		VALUES ($1, $2, $3, $4, now() + make_interval(secs => $5))
		ON CONFLICT (endpoint, key) DO NOTHING`,
		idempotencyEndpoint, cmd.IdempotencyKey, hash[:], statusInProgress, s.cfg.IdempotencyTTL.Seconds())
	if err != nil {
		// another request holds the index entry and has not committed yet
		if pgErr := pgError(err); pgErr != nil && pgErr.Code == codeLockNotAvailable {
			return claim{}, domain.ErrIdempotencyInFlight
		}
		return claim{}, err
	}
	if tag.RowsAffected() == 1 {
		return claim{fresh: true}, nil
	}

	var (
		storedHash []byte
		status     string
		txID       *string
		body       []byte
	)
	if err := tx.QueryRow(ctx, `
		SELECT request_hash, status, transaction_id, response_body
		  FROM idempotency_keys
		 WHERE endpoint = $1 AND key = $2`,
		idempotencyEndpoint, cmd.IdempotencyKey,
	).Scan(&storedHash, &status, &txID, &body); err != nil {
		return claim{}, err
	}

	if !bytes.Equal(storedHash, hash[:]) {
		return claim{}, domain.ErrIdempotencyKeyReused
	}

	switch status {
	case statusSucceeded:
		if txID == nil {
			return claim{}, fmt.Errorf("key %q is succeeded without a transaction id", cmd.IdempotencyKey)
		}
		id, err := domain.ParseTransactionID(*txID)
		if err != nil {
			return claim{}, err
		}
		return claim{transactionID: id}, nil
	case statusFailed:
		return claim{failure: decodeFailure(body)}, nil
	default:
		return claim{}, domain.ErrIdempotencyInFlight
	}
}

func (s *Store) markFailed(ctx context.Context, tx pgx.Tx, cmd domain.TransferCommand, reason string, cause error) error {
	body, err := json.Marshal(failureBody{Reason: reason, Message: cause.Error()})
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		UPDATE idempotency_keys
		   SET status = $3, response_code = $4, response_body = $5, completed_at = now()
		 WHERE endpoint = $1 AND key = $2`,
		idempotencyEndpoint, cmd.IdempotencyKey, statusFailed, responseFailed, body)
	return err
}
