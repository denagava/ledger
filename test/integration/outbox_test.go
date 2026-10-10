package integration_test

import (
	"context"
	"encoding/json"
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
		          outbox, processed_events`)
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

func transfer(t *testing.T, s *postgres.Store, from, to domain.AccountID, units int64, key string) {
	t.Helper()

	id, err := domain.NewTransactionID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Transfer(t.Context(), domain.TransferCommand{
		TransactionID:  id,
		IdempotencyKey: key,
		From:           from,
		To:             to,
		Amount:         domain.Money{Amount: units, Currency: rub},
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

// collector is the downstream service: it records what it was asked to handle,
// so a duplicate delivery would show up as a second entry for one event_id.
type collector struct {
	mu     sync.Mutex
	events []domain.TransferCompletedPayload
}

func (c *collector) handle(_ context.Context, msg outbox.Message) error {
	var parsed domain.TransferCompletedPayload
	if err := json.Unmarshal(msg.Payload, &parsed); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, parsed)
	return nil
}

func (c *collector) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
}

func TestTransferReachesKafkaAndIsDeduplicated(t *testing.T) {
	s := newStore(t)

	topic := fmt.Sprintf("ledger.events.%d", time.Now().UnixNano())
	group := topic + ".group"

	publisher, err := kafka.NewPublisher([]string{brokerAddr}, topic)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = publisher.Close() }()

	dispatcher := outbox.NewDispatcher(s, publisher, outbox.Config{
		BatchSize:   10,
		MaxAttempts: 5,
	}, slog.New(slog.DiscardHandler))

	funding := newAccount(t, s, true)
	a := newAccount(t, s, false)
	b := newAccount(t, s, false)

	transfer(t, s, funding, a, 1000, "fund-a")
	transfer(t, s, a, b, 300, "a-to-b-1")
	transfer(t, s, a, b, 200, "a-to-b-2")

	const wantEvents = 3
	if n := scalar(t, `SELECT count(*) FROM outbox WHERE published_at IS NULL`); n != wantEvents {
		t.Fatalf("outbox holds %d pending events, want %d", n, wantEvents)
	}

	published, err := dispatcher.Once(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if published != wantEvents {
		t.Fatalf("published %d, want %d", published, wantEvents)
	}
	if n := scalar(t, `SELECT count(*) FROM outbox WHERE published_at IS NULL`); n != 0 {
		t.Errorf("%d events stayed pending", n)
	}

	sink := &collector{}
	consumer, err := kafka.NewConsumer([]string{brokerAddr}, topic, group, "projector", s, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	drain(t, consumer, sink, wantEvents)

	if got := sink.count(); got != wantEvents {
		t.Fatalf("consumer handled %d events, want %d", got, wantEvents)
	}
	if n := scalar(t, `SELECT count(*) FROM processed_events WHERE consumer = 'projector'`); n != wantEvents {
		t.Errorf("processed_events holds %d rows, want %d", n, wantEvents)
	}

	seen := make(map[string]int)
	for _, e := range sink.events {
		seen[e.EventID]++
		var sum int64
		for _, entry := range e.Entries {
			if entry.Direction == "debit" {
				sum += entry.Units
			} else {
				sum -= entry.Units
			}
		}
		if sum != 0 {
			t.Errorf("event %s does not balance: %d", e.EventID, sum)
		}
	}
	for id, times := range seen {
		if times != 1 {
			t.Errorf("event %s handled %d times on first delivery", id, times)
		}
	}

	// at-least-once: the publisher may send the same rows again after a crash
	// between produce and commit. Replay them and require the consumer to skip.
	if _, err := pool.Exec(t.Context(),
		`UPDATE outbox SET published_at = NULL, attempts = 0`); err != nil {
		t.Fatal(err)
	}
	republished, err := dispatcher.Once(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if republished != wantEvents {
		t.Fatalf("republished %d, want %d", republished, wantEvents)
	}

	drain(t, consumer, sink, 0)

	if got := sink.count(); got != wantEvents {
		t.Fatalf("duplicates reached the handler: %d events handled, want %d", got, wantEvents)
	}
	if n := scalar(t, `SELECT count(*) FROM processed_events WHERE consumer = 'projector'`); n != wantEvents {
		t.Errorf("processed_events grew to %d rows, want %d", n, wantEvents)
	}
}

// drain polls until the handler saw want new events, or until the topic goes
// quiet. want = 0 means "poll a few times and expect nothing new".
func drain(t *testing.T, consumer *kafka.Consumer, sink *collector, want int) {
	t.Helper()

	before := sink.count()
	deadline := time.Now().Add(30 * time.Second)
	quiet := 0

	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		handled, err := consumer.Poll(ctx, sink.handle)
		cancel()
		if err != nil {
			t.Fatal(err)
		}

		if sink.count()-before >= want && want > 0 {
			return
		}
		if handled == 0 {
			quiet++
			if quiet >= 3 {
				return
			}
			continue
		}
		quiet = 0
	}
	if want > 0 {
		t.Fatalf("timed out waiting for %d events, handler saw %d", want, sink.count()-before)
	}
}
