package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/denagava/ledger/internal/domain"
)

var tracer = otel.Tracer("github.com/denagava/ledger/internal/postgres")

type target struct {
	account  domain.AccountID
	currency domain.Currency
}

type balanceRow struct {
	balance       int64
	version       int64
	allowNegative bool
}

func (s *Store) Transfer(ctx context.Context, cmd domain.TransferCommand) (domain.TransferResult, error) {
	if err := cmd.Validate(); err != nil {
		return domain.TransferResult{}, err
	}
	t, err := cmd.Transaction()
	if err != nil {
		return domain.TransferResult{}, err
	}

	ctx, span := tracer.Start(ctx, "ledger.Transfer")
	defer span.End()
	span.SetAttributes(
		attribute.String("ledger.strategy", string(s.cfg.Strategy)),
		attribute.String("ledger.transaction_id", cmd.TransactionID.String()),
		attribute.String("ledger.currency", string(cmd.Amount.Currency)),
	)

	var res domain.TransferResult
	attempts := 0
	if err := s.withRetry(ctx, "transfer", func(attempt int) error {
		attempts = attempt
		var inner error
		res, inner = s.transferOnce(ctx, cmd, t)
		return inner
	}); err != nil {
		span.SetAttributes(attribute.Int("ledger.attempts", attempts))
		span.SetStatus(codes.Error, err.Error())
		return domain.TransferResult{}, err
	}
	span.SetAttributes(
		attribute.Int("ledger.attempts", attempts),
		attribute.Bool("ledger.replayed", res.Replayed),
	)
	return res, nil
}

func (s *Store) transferOnce(ctx context.Context, cmd domain.TransferCommand, t *domain.Transaction) (domain.TransferResult, error) {
	var opts pgx.TxOptions
	if s.cfg.Strategy == Serializable {
		opts.IsoLevel = pgx.Serializable
	}

	tx, err := s.pool.BeginTx(ctx, opts)
	if err != nil {
		return domain.TransferResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx,
		fmt.Sprintf("SET LOCAL lock_timeout = '%dms'", s.cfg.LockTimeout.Milliseconds()),
	); err != nil {
		return domain.TransferResult{}, err
	}

	claimed, err := s.claimKey(ctx, tx, cmd)
	if err != nil {
		return domain.TransferResult{}, err
	}
	if !claimed.fresh {
		if claimed.failure != nil {
			return domain.TransferResult{}, claimed.failure
		}
		loaded, err := loadTransaction(ctx, tx, claimed.transactionID)
		if err != nil {
			return domain.TransferResult{}, err
		}
		return domain.TransferResult{Transaction: loaded, Replayed: true}, nil
	}

	deltas := t.Deltas()
	balances, err := s.readBalances(ctx, tx, deltas)
	if err != nil {
		return domain.TransferResult{}, translate(err)
	}

	if rejection := s.checkFunds(ctx, tx, deltas, balances); rejection != nil {
		reason, ok := recordableReason(rejection)
		if !ok {
			return domain.TransferResult{}, rejection
		}
		if err := s.markFailed(ctx, tx, cmd, reason, rejection); err != nil {
			return domain.TransferResult{}, err
		}
		// committing is the point: the same key must replay the same rejection
		if err := tx.Commit(ctx); err != nil {
			return domain.TransferResult{}, err
		}
		return domain.TransferResult{}, rejection
	}

	if err := s.write(ctx, tx, cmd, t, deltas, balances); err != nil {
		return domain.TransferResult{}, s.reportConstraint(ctx, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.TransferResult{}, s.reportConstraint(ctx, err)
	}
	return domain.TransferResult{Transaction: t}, nil
}

func (s *Store) readBalances(ctx context.Context, tx pgx.Tx, deltas []domain.Delta) (map[target]balanceRow, error) {
	pairs := make([]string, 0, len(deltas))
	args := make([]any, 0, len(deltas)*2)
	for i, d := range deltas {
		pairs = append(pairs, fmt.Sprintf("($%d::uuid, $%d::char(3))", 2*i+1, 2*i+2))
		args = append(args, d.AccountID.String(), string(d.Currency))
	}

	query := `SELECT account_id, currency, balance, version, allow_negative
	            FROM account_balances
	           WHERE (account_id, currency) IN (` + strings.Join(pairs, ", ") + `)
	           ORDER BY account_id, currency COLLATE "C"`
	if s.cfg.Strategy == Locking {
		// LockRows sits above Sort, so the locks are taken in the sorted order
		// and two opposite transfers cannot build a cycle
		query += ` FOR UPDATE`
	}

	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[target]balanceRow, len(deltas))
	for rows.Next() {
		var (
			accountID string
			currency  string
			row       balanceRow
		)
		if err := rows.Scan(&accountID, &currency, &row.balance, &row.version, &row.allowNegative); err != nil {
			return nil, err
		}
		id, err := domain.ParseAccountID(accountID)
		if err != nil {
			return nil, err
		}
		out[target{id, domain.Currency(strings.TrimSpace(currency))}] = row
	}
	return out, rows.Err()
}

func (s *Store) checkFunds(ctx context.Context, tx pgx.Tx, deltas []domain.Delta, balances map[target]balanceRow) error {
	for _, d := range deltas {
		key := target{d.AccountID, d.Currency}
		row, ok := balances[key]
		if !ok {
			return classifyMissingBalance(ctx, tx, d.AccountID)
		}

		next := row.balance + d.Amount
		if (d.Amount > 0 && next < row.balance) || (d.Amount < 0 && next > row.balance) {
			return fmt.Errorf("%w: balance %d of %s/%s cannot absorb %d",
				domain.ErrOverflow, row.balance, d.AccountID, d.Currency, d.Amount)
		}
		if next < 0 && !row.allowNegative {
			return fmt.Errorf("%w: %s/%s has %d, needs %d",
				domain.ErrInsufficientFunds, d.AccountID, d.Currency, row.balance, -d.Amount)
		}
	}
	return nil
}

func (s *Store) write(
	ctx context.Context,
	tx pgx.Tx,
	cmd domain.TransferCommand,
	t *domain.Transaction,
	deltas []domain.Delta,
	balances map[target]balanceRow,
) error {
	body, err := json.Marshal(map[string]string{"transaction_id": t.ID.String()})
	if err != nil {
		return err
	}

	eventID, err := domain.NewEventID()
	if err != nil {
		return err
	}
	event, err := domain.NewTransferCompleted(eventID, t)
	if err != nil {
		return err
	}

	batch := &pgx.Batch{}
	batch.Queue(`INSERT INTO transactions (id, kind, reference, created_at) VALUES ($1, $2, $3, $4)`,
		t.ID.String(), string(t.Kind), nullable(t.Reference), t.CreatedAt)

	for _, e := range t.Entries {
		batch.Queue(`
			INSERT INTO entries (transaction_id, seq, account_id, currency, direction, amount)
			VALUES ($1, $2, $3, $4, $5::entry_direction, $6)`,
			t.ID.String(), e.Seq, e.AccountID.String(), string(e.Amount.Currency),
			e.Direction.String(), e.Amount.Amount)
	}

	for _, d := range deltas {
		if s.cfg.Strategy == Optimistic {
			batch.Queue(`
				UPDATE account_balances
				   SET balance = balance + $3, version = version + 1, updated_at = now()
				 WHERE account_id = $1 AND currency = $2 AND version = $4`,
				d.AccountID.String(), string(d.Currency), d.Amount, balances[target{d.AccountID, d.Currency}].version)
			continue
		}
		batch.Queue(`
			UPDATE account_balances
			   SET balance = balance + $3, version = version + 1, updated_at = now()
			 WHERE account_id = $1 AND currency = $2`,
			d.AccountID.String(), string(d.Currency), d.Amount)
	}

	batch.Queue(`
		UPDATE idempotency_keys
		   SET status = $3, response_code = $4, response_body = $5,
		       transaction_id = $6, completed_at = now()
		 WHERE endpoint = $1 AND key = $2`,
		idempotencyEndpoint, cmd.IdempotencyKey, statusSucceeded, responseOK, body, t.ID.String())

	// the event is committed with the ledger write, so it cannot be lost and
	// cannot describe a transfer that never happened
	batch.Queue(`
		INSERT INTO outbox (event_id, event_type, aggregate_type, aggregate_id, partition_key, payload)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		event.ID.String(), string(event.Type), event.AggregateType,
		event.AggregateID, event.PartitionKey, event.Payload)

	results := tx.SendBatch(ctx, batch)
	err = consumeBatch(results, len(t.Entries), deltas, s.cfg.Strategy)
	closeErr := results.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func consumeBatch(results pgx.BatchResults, entryCount int, deltas []domain.Delta, strategy Strategy) error {
	if _, err := results.Exec(); err != nil {
		return err
	}
	for i := 0; i < entryCount; i++ {
		if _, err := results.Exec(); err != nil {
			return err
		}
	}
	for _, d := range deltas {
		tag, err := results.Exec()
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			continue
		}
		if strategy == Optimistic {
			return fmt.Errorf("%w: %s/%s", errVersionConflict, d.AccountID, d.Currency)
		}
		return fmt.Errorf("balance row %s/%s was not updated", d.AccountID, d.Currency)
	}
	// idempotency row, then the outbox event
	if _, err := results.Exec(); err != nil {
		return err
	}
	_, err := results.Exec()
	return err
}

// reportConstraint logs the constraints that should already have been ruled out
// in process. Hitting one means a check above is wrong, not that input was bad.
func (s *Store) reportConstraint(ctx context.Context, err error) error {
	translated := translate(err)
	if pgErr := pgError(err); pgErr != nil && translated != err {
		s.log.ErrorContext(ctx, "database rejected a transfer that passed the in-process checks",
			"code", pgErr.Code, "constraint", pgErr.ConstraintName, "message", pgErr.Message)
	}
	return translated
}

func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
