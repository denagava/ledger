package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/denagava/ledger/internal/domain"
	"github.com/denagava/ledger/internal/outbox"
	"github.com/denagava/ledger/internal/postgres"
)

const maxAttempts = 3

func collectSender(into *[][]outbox.Message) func(context.Context, []outbox.Message) error {
	return func(_ context.Context, msgs []outbox.Message) error {
		batch := make([]outbox.Message, len(msgs))
		copy(batch, msgs)
		*into = append(*into, batch)
		return nil
	}
}

func TestTransferWritesOutboxEventInTheSameTransaction(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	b := newAccount(t, s, false, rub)

	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})
	res := mustTransfer(t, s, a, b, domain.Money{Amount: 300, Currency: rub})

	if n := scalar(t, `SELECT count(*) FROM outbox`); n != 2 {
		t.Fatalf("got %d outbox rows, want 2", n)
	}
	if n := scalar(t, `SELECT count(*) FROM outbox WHERE published_at IS NOT NULL`); n != 0 {
		t.Errorf("%d rows are already marked published", n)
	}

	var (
		eventType   string
		aggregateID string
		payload     []byte
	)
	err := pool.QueryRow(context.Background(), `
		SELECT event_type, aggregate_id, payload
		  FROM outbox
		 WHERE aggregate_id = $1`, res.Transaction.ID.String(),
	).Scan(&eventType, &aggregateID, &payload)
	if err != nil {
		t.Fatal(err)
	}

	if eventType != string(domain.EventTransferCompleted) {
		t.Errorf("event_type: got %q", eventType)
	}

	var parsed domain.TransferCompletedPayload
	if err := json.Unmarshal(payload, &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed.TransactionID != res.Transaction.ID.String() {
		t.Errorf("payload transaction: got %s, want %s", parsed.TransactionID, res.Transaction.ID)
	}
	if len(parsed.Entries) != 2 {
		t.Fatalf("payload has %d entries, want 2", len(parsed.Entries))
	}
	// the event must carry the same double entry as the ledger
	var sum int64
	for _, e := range parsed.Entries {
		if e.Direction == "debit" {
			sum += e.Units
		} else {
			sum -= e.Units
		}
	}
	if sum != 0 {
		t.Errorf("event entries do not balance: %d", sum)
	}
}

func TestRejectedTransferWritesNoEvent(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	b := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 100, Currency: rub})

	if _, err := transfer(s, a, b, domain.Money{Amount: 5000, Currency: rub}, "broke"); !errors.Is(err, domain.ErrInsufficientFunds) {
		t.Fatalf("got %v, want ErrInsufficientFunds", err)
	}
	// one event from funding, none from the rejection
	if n := scalar(t, `SELECT count(*) FROM outbox`); n != 1 {
		t.Fatalf("got %d outbox rows, want 1", n)
	}
}

func TestReplayedTransferWritesNoSecondEvent(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	b := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

	amount := domain.Money{Amount: 250, Currency: rub}
	if _, err := transfer(s, a, b, amount, "once"); err != nil {
		t.Fatal(err)
	}
	if _, err := transfer(s, a, b, amount, "once"); err != nil {
		t.Fatal(err)
	}

	if n := scalar(t, `SELECT count(*) FROM outbox`); n != 2 {
		t.Fatalf("got %d outbox rows, want 2 (funding + one transfer)", n)
	}
}

func TestDispatchMarksPublished(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

	var batches [][]outbox.Message
	n, err := s.Dispatch(context.Background(), 10, maxAttempts, collectSender(&batches))
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("dispatched %d, want 1", n)
	}
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("sender saw %v", batches)
	}

	msg := batches[0][0]
	if msg.EventID == "" || msg.PartitionKey == "" || len(msg.Payload) == 0 {
		t.Errorf("incomplete message: %+v", msg)
	}
	if msg.EventType != string(domain.EventTransferCompleted) {
		t.Errorf("event type: got %q", msg.EventType)
	}

	if n := scalar(t, `SELECT count(*) FROM outbox WHERE published_at IS NULL`); n != 0 {
		t.Errorf("%d rows left unpublished", n)
	}
	if n := scalar(t, `SELECT attempts FROM outbox`); n != 1 {
		t.Errorf("attempts: got %d, want 1", n)
	}

	// nothing left to do on the next tick
	again, err := s.Dispatch(context.Background(), 10, maxAttempts, collectSender(&batches))
	if err != nil {
		t.Fatal(err)
	}
	if again != 0 {
		t.Errorf("second dispatch moved %d rows", again)
	}
}

func TestFailedSendLeavesRowsPendingAndCountsAttempts(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

	boom := errors.New("broker is down")
	fail := func(context.Context, []outbox.Message) error { return boom }

	if _, err := s.Dispatch(context.Background(), 10, maxAttempts, fail); !errors.Is(err, boom) {
		t.Fatalf("got %v, want the sender error", err)
	}

	if n := scalar(t, `SELECT count(*) FROM outbox WHERE published_at IS NULL`); n != 1 {
		t.Errorf("row did not stay pending, %d pending", n)
	}
	if n := scalar(t, `SELECT attempts FROM outbox`); n != 1 {
		t.Errorf("attempts: got %d, want 1", n)
	}
	var lastError *string
	if err := pool.QueryRow(context.Background(), `SELECT last_error FROM outbox`).Scan(&lastError); err != nil {
		t.Fatal(err)
	}
	if lastError == nil || *lastError != boom.Error() {
		t.Errorf("last_error: got %v", lastError)
	}

	// a later success publishes it and clears the error
	var batches [][]outbox.Message
	if n, err := s.Dispatch(context.Background(), 10, maxAttempts, collectSender(&batches)); err != nil || n != 1 {
		t.Fatalf("recovery dispatch: %d, %v", n, err)
	}
	if n := scalar(t, `SELECT count(*) FROM outbox WHERE published_at IS NULL OR last_error IS NOT NULL`); n != 0 {
		t.Errorf("row not cleanly published, %d rows off", n)
	}
}

func TestPoisonRowDoesNotBlockTheQueue(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

	boom := errors.New("poison")
	fail := func(context.Context, []outbox.Message) error { return boom }
	for i := 0; i < maxAttempts; i++ {
		if _, err := s.Dispatch(context.Background(), 10, maxAttempts, fail); !errors.Is(err, boom) {
			t.Fatalf("attempt %d: got %v", i, err)
		}
	}

	pending, stuck, err := s.OutboxBacklog(context.Background(), maxAttempts)
	if err != nil {
		t.Fatal(err)
	}
	if pending != 0 || stuck != 1 {
		t.Fatalf("backlog: pending=%d stuck=%d, want 0 and 1", pending, stuck)
	}

	// a healthy event behind the poison one still gets out
	b := newAccount(t, s, false, rub)
	mustTransfer(t, s, a, b, domain.Money{Amount: 100, Currency: rub})

	var batches [][]outbox.Message
	n, err := s.Dispatch(context.Background(), 10, maxAttempts, collectSender(&batches))
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("dispatched %d, want 1: the poison row is blocking the head", n)
	}
}

func TestCleanupRemovesOnlyOldPublishedRows(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	b := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

	var batches [][]outbox.Message
	if _, err := s.Dispatch(context.Background(), 10, maxAttempts, collectSender(&batches)); err != nil {
		t.Fatal(err)
	}
	// age the published row
	if _, err := pool.Exec(context.Background(),
		`UPDATE outbox SET published_at = now() - interval '3 days' WHERE published_at IS NOT NULL`); err != nil {
		t.Fatal(err)
	}
	// and leave one unpublished
	mustTransfer(t, s, a, b, domain.Money{Amount: 100, Currency: rub})

	removed, err := s.DeletePublishedBefore(context.Background(), time.Now().Add(-48*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Fatalf("removed %d rows, want 1", removed)
	}
	if n := scalar(t, `SELECT count(*) FROM outbox`); n != 1 {
		t.Errorf("%d rows left, want 1", n)
	}
	if n := scalar(t, `SELECT count(*) FROM outbox WHERE published_at IS NULL`); n != 1 {
		t.Errorf("cleanup touched an unpublished row")
	}
}

func TestMarkProcessedDeduplicates(t *testing.T) {
	s := newStore(t, postgres.Locking)

	id, err := domain.NewEventID()
	if err != nil {
		t.Fatal(err)
	}

	fresh, err := s.MarkProcessed(context.Background(), "projector", id.String())
	if err != nil {
		t.Fatal(err)
	}
	if !fresh {
		t.Fatal("first delivery must be fresh")
	}

	fresh, err = s.MarkProcessed(context.Background(), "projector", id.String())
	if err != nil {
		t.Fatal(err)
	}
	if fresh {
		t.Fatal("second delivery of the same event must be skipped")
	}

	// a different consumer handles the same event independently
	fresh, err = s.MarkProcessed(context.Background(), "notifier", id.String())
	if err != nil {
		t.Fatal(err)
	}
	if !fresh {
		t.Fatal("another consumer must still see the event")
	}
}

func TestConcurrentDispatchersDoNotDoubleSend(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	b := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 10000, Currency: rub})
	for i := 0; i < 20; i++ {
		mustTransfer(t, s, a, b, domain.Money{Amount: 10, Currency: rub})
	}

	total := scalar(t, `SELECT count(*) FROM outbox`)

	type result struct {
		seen []outbox.Message
		err  error
	}
	results := make(chan result, 4)
	for i := 0; i < 4; i++ {
		go func() {
			var batches [][]outbox.Message
			_, err := s.Dispatch(context.Background(), 5, maxAttempts, collectSender(&batches))
			var flat []outbox.Message
			for _, b := range batches {
				flat = append(flat, b...)
			}
			results <- result{seen: flat, err: err}
		}()
	}

	seen := make(map[string]int)
	for i := 0; i < 4; i++ {
		r := <-results
		if r.err != nil {
			t.Fatalf("dispatcher %d: %v", i, r.err)
		}
		for _, m := range r.seen {
			seen[m.EventID]++
		}
	}

	for id, times := range seen {
		if times != 1 {
			t.Errorf("event %s was claimed %d times", id, times)
		}
	}
	if int64(len(seen)) > total {
		t.Errorf("claimed %d distinct events but only %d exist", len(seen), total)
	}
}
