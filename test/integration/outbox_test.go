package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/denagava/ledger/internal/domain"
	"github.com/denagava/ledger/internal/outbox"
	"github.com/denagava/ledger/internal/outbox/kafka"
	"github.com/denagava/ledger/internal/postgres"
)

var rub = domain.Currency("RUB")

func newStore(t *testing.T) *postgres.Store {
	t.Helper()
	if testing.Short() {
		t.Skip("needs docker, skipped with -short")
	}

	_, err := pool.Exec(t.Context(),
		`TRUNCATE entries, transactions, account_balances, accounts, idempotency_keys,
		          outbox, processed_events, account_turnover`)
	if err != nil {
		t.Fatal(err)
	}

	return postgres.NewStore(pool, postgres.Config{
		Strategy:       postgres.Locking,
		MaxAttempts:    5,
		LockTimeout:    3 * time.Second,
		IdempotencyTTL: time.Hour,
	}, slog.New(slog.DiscardHandler))
}

func newAccount(t *testing.T, s *postgres.Store, allowNegative bool) domain.AccountID {
	t.Helper()

	id, err := domain.NewAccountID()
	if err != nil {
		t.Fatal(err)
	}
	kind := "asset"
	if allowNegative {
		kind = "equity"
	}
	if err := s.CreateAccount(t.Context(), postgres.NewAccount{
		ID: id, OwnerID: id.String(), Kind: kind, AllowNegative: allowNegative,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.OpenCurrency(t.Context(), id, rub); err != nil {
		t.Fatal(err)
	}
	return id
}

func transfer(t *testing.T, s *postgres.Store, from, to domain.AccountID, units int64, ref string) {
	t.Helper()

	id, err := domain.NewTransactionID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Transfer(t.Context(), domain.TransferCommand{
		TransactionID:  id,
		IdempotencyKey: ref,
		From:           from,
		To:             to,
		Amount:         domain.Money{Amount: units, Currency: rub},
		Reference:      ref,
		At:             time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
}

func scalar(t *testing.T, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

type turnover struct {
	debit   int64
	credit  int64
	entries int64
}

func readTurnover(t *testing.T, id domain.AccountID) turnover {
	t.Helper()

	var tn turnover
	err := pool.QueryRow(t.Context(), `
		SELECT coalesce(sum(debit_units), 0), coalesce(sum(credit_units), 0), coalesce(sum(entries), 0)
		  FROM account_turnover WHERE account_id = $1`, id.String(),
	).Scan(&tn.debit, &tn.credit, &tn.entries)
	if err != nil {
		t.Fatal(err)
	}
	return tn
}

func newTopic(t *testing.T) (topic, group string) {
	t.Helper()
	topic = fmt.Sprintf("ledger.events.%d", time.Now().UnixNano())
	return topic, topic + ".group"
}

// poll drives the consumer until it goes quiet, and reports what it did.
func poll(t *testing.T, consumer *kafka.Consumer, rounds int) (applied, duplicates int, err error) {
	t.Helper()

	quiet := 0
	for i := 0; i < rounds; i++ {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		res, pollErr := consumer.Poll(ctx)
		cancel()

		applied += res.Applied
		duplicates += res.Duplicates
		if pollErr != nil {
			return applied, duplicates, pollErr
		}
		if res.Fetched == 0 {
			quiet++
			if quiet >= 3 {
				return applied, duplicates, nil
			}
			continue
		}
		quiet = 0
	}
	return applied, duplicates, nil
}

func TestTransferReachesKafkaAndIsDeduplicated(t *testing.T) {
	s := newStore(t)
	topic, group := newTopic(t)

	publisher, err := kafka.NewPublisher([]string{brokerAddr}, topic)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = publisher.Close() }()

	dispatcher := outbox.NewDispatcher(s, publisher, outbox.Config{
		BatchSize: 10, MaxAttempts: 5,
	}, slog.New(slog.DiscardHandler))

	funding := newAccount(t, s, true)
	a := newAccount(t, s, false)
	b := newAccount(t, s, false)

	transfer(t, s, funding, a, 1000, "fund")
	transfer(t, s, a, b, 300, "ok-1")
	transfer(t, s, a, b, 200, "ok-2")

	const wantEvents = 3
	if n := scalar(t, `SELECT count(*) FROM outbox WHERE published_at IS NULL`); n != wantEvents {
		t.Fatalf("outbox holds %d pending events, want %d", n, wantEvents)
	}

	if published, err := dispatcher.Once(t.Context()); err != nil || published != wantEvents {
		t.Fatalf("published %d, err %v", published, err)
	}
	if n := scalar(t, `SELECT count(*) FROM outbox WHERE published_at IS NULL`); n != 0 {
		t.Errorf("%d events stayed pending", n)
	}

	projector := postgres.NewProjector(pool, "turnover", slog.New(slog.DiscardHandler))
	consumer, err := kafka.NewConsumer([]string{brokerAddr}, topic, group, projector, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	applied, duplicates, err := poll(t, consumer, 20)
	if err != nil {
		t.Fatal(err)
	}
	if applied != wantEvents || duplicates != 0 {
		t.Fatalf("first delivery: applied %d, duplicates %d, want %d and 0", applied, duplicates, wantEvents)
	}

	if got := readTurnover(t, a); got != (turnover{debit: 1000, credit: 500, entries: 3}) {
		t.Errorf("turnover of the sender: %+v", got)
	}
	if got := readTurnover(t, b); got != (turnover{debit: 500, entries: 2}) {
		t.Errorf("turnover of the receiver: %+v", got)
	}
	if n := scalar(t, `SELECT count(*) FROM processed_events`); n != wantEvents {
		t.Errorf("processed_events holds %d rows, want %d", n, wantEvents)
	}

	// at-least-once: the publisher may send the same rows again after a crash
	// between produce and commit. Replay them and require no double counting.
	if _, err := pool.Exec(t.Context(), `UPDATE outbox SET published_at = NULL, attempts = 0`); err != nil {
		t.Fatal(err)
	}
	if republished, err := dispatcher.Once(t.Context()); err != nil || republished != wantEvents {
		t.Fatalf("republished %d, err %v", republished, err)
	}

	applied, duplicates, err = poll(t, consumer, 20)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 0 || duplicates != wantEvents {
		t.Fatalf("replay: applied %d, duplicates %d, want 0 and %d", applied, duplicates, wantEvents)
	}
	if got := readTurnover(t, a); got != (turnover{debit: 1000, credit: 500, entries: 3}) {
		t.Errorf("replay changed the projection: %+v", got)
	}
	if n := scalar(t, `SELECT count(*) FROM processed_events`); n != wantEvents {
		t.Errorf("processed_events grew to %d rows, want %d", n, wantEvents)
	}
}

// failing handler: refuses one event, then stops refusing
type flaky struct {
	inner    kafka.Handler
	mu       sync.Mutex
	failOn   string
	attempts int
}

func (f *flaky) Handle(ctx context.Context, msg outbox.Message) (bool, error) {
	f.mu.Lock()
	target := f.failOn
	f.mu.Unlock()

	if target != "" && containsRef(msg.Payload, target) {
		f.mu.Lock()
		f.attempts++
		f.mu.Unlock()
		return false, errors.New("downstream is down")
	}
	return f.inner.Handle(ctx, msg)
}

func (f *flaky) recover() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failOn = ""
}

func containsRef(payload []byte, ref string) bool {
	var parsed domain.TransferCompletedPayload
	if err := json.Unmarshal(payload, &parsed); err != nil {
		return false
	}
	return parsed.Reference == ref
}

// A handler that fails must leave no trace: the deduplication marker and the
// projection commit together, so the event comes back whole on redelivery.
func TestFailedHandlerDoesNotLoseTheEvent(t *testing.T) {
	s := newStore(t)
	topic, group := newTopic(t)

	publisher, err := kafka.NewPublisher([]string{brokerAddr}, topic)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = publisher.Close() }()

	dispatcher := outbox.NewDispatcher(s, publisher, outbox.Config{
		BatchSize: 10, MaxAttempts: 5,
	}, slog.New(slog.DiscardHandler))

	funding := newAccount(t, s, true)
	a := newAccount(t, s, false)
	b := newAccount(t, s, false)

	transfer(t, s, funding, a, 1000, "fund")
	transfer(t, s, a, b, 300, "ok")
	transfer(t, s, a, b, 200, "boom")

	if published, err := dispatcher.Once(t.Context()); err != nil || published != 3 {
		t.Fatalf("published %d, err %v", published, err)
	}

	handler := &flaky{
		inner:  postgres.NewProjector(pool, "turnover", slog.New(slog.DiscardHandler)),
		failOn: "boom",
	}
	consumer, err := kafka.NewConsumer([]string{brokerAddr}, topic, group, handler, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	if _, _, err := poll(t, consumer, 5); err == nil {
		t.Fatal("expected the poll to surface the handler failure")
	}
	if handler.attempts == 0 {
		t.Fatal("the failing event was never offered to the handler")
	}

	// the refused event left nothing behind
	if n := scalar(t, `SELECT count(*) FROM processed_events`); n != 2 {
		t.Errorf("processed_events holds %d rows, want 2", n)
	}
	if got := readTurnover(t, b); got != (turnover{debit: 300, entries: 1}) {
		t.Errorf("receiver turnover after the failure: %+v", got)
	}

	handler.recover()

	applied, duplicates, err := poll(t, consumer, 20)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 1 {
		t.Errorf("recovery applied %d events, want 1", applied)
	}
	// the two events that already succeeded come back with the failed one and
	// must be recognised instead of applied twice
	if duplicates != 2 {
		t.Errorf("recovery saw %d duplicates, want 2", duplicates)
	}

	if n := scalar(t, `SELECT count(*) FROM processed_events`); n != 3 {
		t.Errorf("processed_events holds %d rows, want 3", n)
	}
	if got := readTurnover(t, a); got != (turnover{debit: 1000, credit: 500, entries: 3}) {
		t.Errorf("sender turnover after recovery: %+v", got)
	}
	if got := readTurnover(t, b); got != (turnover{debit: 500, entries: 2}) {
		t.Errorf("receiver turnover after recovery: %+v", got)
	}
}
