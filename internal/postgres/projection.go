package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/denagava/ledger/internal/domain"
	"github.com/denagava/ledger/internal/outbox"
)

// Projector applies an event and its deduplication marker in one transaction.
// Marking first and applying after would lose the event: a failed apply does
// not commit the offset, the broker redelivers, and the marker says "done".
type Projector struct {
	pool *pgxpool.Pool
	name string
	log  *slog.Logger
}

func NewProjector(pool *pgxpool.Pool, name string, log *slog.Logger) *Projector {
	return &Projector{pool: pool, name: name, log: log}
}

func (p *Projector) Name() string { return p.name }

func (p *Projector) Handle(ctx context.Context, msg outbox.Message) (bool, error) {
	if msg.EventID == "" {
		return false, fmt.Errorf("event without an id, type %q", msg.EventType)
	}

	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2)
		ON CONFLICT (consumer, event_id) DO NOTHING`, p.name, msg.EventID)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		return false, tx.Commit(ctx)
	}

	switch msg.EventType {
	case string(domain.EventTransferCompleted):
		if err := applyTransferCompleted(ctx, tx, msg.Payload); err != nil {
			return false, err
		}
	default:
		// the ledger stays the source of truth and the projection can be
		// rebuilt, so an unknown type is skipped instead of blocking the queue
		p.log.Warn("unknown event type skipped", "consumer", p.name,
			"event_type", msg.EventType, "event_id", msg.EventID)
	}

	return true, tx.Commit(ctx)
}

func applyTransferCompleted(ctx context.Context, tx pgx.Tx, payload []byte) error {
	var event domain.TransferCompletedPayload
	if err := json.Unmarshal(payload, &event); err != nil {
		return fmt.Errorf("decode transfer completed: %w", err)
	}

	day := event.OccurredAt.UTC().Format("2006-01-02")
	for _, entry := range event.Entries {
		var debit, credit int64
		if entry.Direction == domain.Debit.String() {
			debit = entry.Units
		} else {
			credit = entry.Units
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO account_turnover (account_id, currency, day, debit_units, credit_units, entries)
			VALUES ($1, $2, $3::date, $4, $5, 1)
			ON CONFLICT (account_id, currency, day) DO UPDATE
			   SET debit_units  = account_turnover.debit_units + EXCLUDED.debit_units,
			       credit_units = account_turnover.credit_units + EXCLUDED.credit_units,
			       entries      = account_turnover.entries + 1,
			       updated_at   = now()`,
			entry.AccountID, entry.Currency, day, debit, credit); err != nil {
			return err
		}
	}
	return nil
}
