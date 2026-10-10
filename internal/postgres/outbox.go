package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/denagava/ledger/internal/outbox"
)

func (s *Store) Dispatch(
	ctx context.Context,
	limit, maxAttempts int,
	send func(context.Context, []outbox.Message) error,
) (int, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// attempts < maxAttempts keeps a poison row from blocking the queue head:
	// ORDER BY id would hand it to every batch and fail all of them
	rows, err := tx.Query(ctx, `
		SELECT id, event_id, event_type, partition_key, payload
		  FROM outbox
		 WHERE published_at IS NULL AND attempts < $2
		 ORDER BY id
		 LIMIT $1
		 FOR UPDATE SKIP LOCKED`, limit, maxAttempts)
	if err != nil {
		return 0, err
	}

	var (
		ids      []int64
		messages []outbox.Message
	)
	for rows.Next() {
		var (
			id  int64
			msg outbox.Message
		)
		if err := rows.Scan(&id, &msg.EventID, &msg.EventType, &msg.PartitionKey, &msg.Payload); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
		messages = append(messages, msg)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(messages) == 0 {
		return 0, tx.Commit(ctx)
	}

	if sendErr := send(ctx, messages); sendErr != nil {
		// the failure is recorded and committed so attempts grows; the rows stay
		// unpublished and come back on the next tick
		if _, err := tx.Exec(ctx, `
			UPDATE outbox
			   SET attempts = attempts + 1, last_error = $2
			 WHERE id = ANY($1)`, ids, sendErr.Error()); err != nil {
			return 0, err
		}
		if err := tx.Commit(ctx); err != nil {
			return 0, err
		}
		return 0, sendErr
	}

	if _, err := tx.Exec(ctx, `
		UPDATE outbox
		   SET published_at = now(), attempts = attempts + 1, last_error = NULL
		 WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		// published but not marked: the next tick republishes and the consumer
		// deduplicates by event_id. This is the at-least-once seam.
		return 0, err
	}
	return len(messages), nil
}

func (s *Store) DeletePublishedBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM outbox WHERE published_at IS NOT NULL AND published_at < $1`, cutoff)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (s *Store) OutboxBacklog(ctx context.Context, maxAttempts int) (pending, stuck int64, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE attempts < $1),
		       count(*) FILTER (WHERE attempts >= $1)
		  FROM outbox
		 WHERE published_at IS NULL`, maxAttempts).Scan(&pending, &stuck)
	return pending, stuck, err
}

// MarkProcessed reports whether this consumer has to handle the event. It is
// the consumer side of at-least-once: the broker may deliver twice, this says
// no the second time.
func (s *Store) MarkProcessed(ctx context.Context, consumer, eventID string) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2)
		ON CONFLICT (consumer, event_id) DO NOTHING`, consumer, eventID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (s *Store) DeleteProcessedBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`DELETE FROM processed_events WHERE processed_at < $1`, cutoff)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
