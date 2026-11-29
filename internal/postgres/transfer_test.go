package postgres_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/denagava/ledger/internal/domain"
	"github.com/denagava/ledger/internal/postgres"
)

var rub = domain.Currency("RUB")

func TestTransferMovesMoney(t *testing.T) {
	for _, strategy := range strategies {
		t.Run(string(strategy), func(t *testing.T) {
			s := newStore(t, strategy)
			funding := newAccount(t, s, true, rub)
			a := newAccount(t, s, false, rub)
			b := newAccount(t, s, false, rub)

			mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})
			res := mustTransfer(t, s, a, b, domain.Money{Amount: 300, Currency: rub})

			if res.Replayed {
				t.Error("a first call must not be a replay")
			}
			if got := balance(t, s, a, rub); got != 700 {
				t.Errorf("sender balance: got %d, want 700", got)
			}
			if got := balance(t, s, b, rub); got != 300 {
				t.Errorf("receiver balance: got %d, want 300", got)
			}
			if got := balance(t, s, funding, rub); got != -1000 {
				t.Errorf("funding balance: got %d, want -1000", got)
			}

			loaded, err := s.Transaction(t.Context(), res.Transaction.ID)
			if err != nil {
				t.Fatal(err)
			}
			if len(loaded.Entries) != 2 {
				t.Fatalf("loaded %d entries, want 2", len(loaded.Entries))
			}
			if loaded.Entries[0].AccountID != b || loaded.Entries[0].Direction != domain.Debit {
				t.Errorf("first entry must debit the receiver: %+v", loaded.Entries[0])
			}

			assertInvariants(t)
		})
	}
}

func TestTransferIsIdempotent(t *testing.T) {
	for _, strategy := range strategies {
		t.Run(string(strategy), func(t *testing.T) {
			s := newStore(t, strategy)
			funding := newAccount(t, s, true, rub)
			a := newAccount(t, s, false, rub)
			b := newAccount(t, s, false, rub)
			mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

			amount := domain.Money{Amount: 250, Currency: rub}
			first, err := transfer(s, a, b, amount, "same-key")
			if err != nil {
				t.Fatal(err)
			}
			second, err := transfer(s, a, b, amount, "same-key")
			if err != nil {
				t.Fatal(err)
			}

			if second.Transaction.ID != first.Transaction.ID {
				t.Errorf("replay returned a different transaction: %s vs %s",
					second.Transaction.ID, first.Transaction.ID)
			}
			if !second.Replayed {
				t.Error("second call must be marked as a replay")
			}
			if got := balance(t, s, b, rub); got != 250 {
				t.Errorf("money moved twice: receiver has %d, want 250", got)
			}
			if n := scalar(t, `SELECT count(*) FROM transactions`); n != 2 {
				t.Errorf("got %d transactions, want 2 (funding + transfer)", n)
			}

			assertInvariants(t)
		})
	}
}

func TestSameKeyWithDifferentRequestIsRejected(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	b := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

	if _, err := transfer(s, a, b, domain.Money{Amount: 100, Currency: rub}, "reused"); err != nil {
		t.Fatal(err)
	}
	_, err := transfer(s, a, b, domain.Money{Amount: 200, Currency: rub}, "reused")
	if !errors.Is(err, domain.ErrIdempotencyKeyReused) {
		t.Fatalf("got %v, want ErrIdempotencyKeyReused", err)
	}
	if got := balance(t, s, b, rub); got != 100 {
		t.Errorf("receiver balance changed: got %d, want 100", got)
	}

	assertInvariants(t)
}

func TestInsufficientFundsIsRecordedAndReplayed(t *testing.T) {
	for _, strategy := range strategies {
		t.Run(string(strategy), func(t *testing.T) {
			s := newStore(t, strategy)
			funding := newAccount(t, s, true, rub)
			a := newAccount(t, s, false, rub)
			b := newAccount(t, s, false, rub)
			mustTransfer(t, s, funding, a, domain.Money{Amount: 100, Currency: rub})

			amount := domain.Money{Amount: 500, Currency: rub}
			_, first := transfer(s, a, b, amount, "poor")
			if !errors.Is(first, domain.ErrInsufficientFunds) {
				t.Fatalf("got %v, want ErrInsufficientFunds", first)
			}

			// the client learns which pair was short, not what is on it
			if want := "insufficient funds: " + a.String() + "/RUB"; first.Error() != want {
				t.Errorf("got %q, want %q", first, want)
			}

			// the same key must give the same answer without recomputing
			_, second := transfer(s, a, b, amount, "poor")
			if !errors.Is(second, domain.ErrInsufficientFunds) {
				t.Fatalf("replay got %v, want ErrInsufficientFunds", second)
			}
			if second.Error() != first.Error() {
				t.Errorf("replay message %q differs from the first %q", second, first)
			}

			if n := scalar(t, `SELECT count(*) FROM entries WHERE amount = 500`); n != 0 {
				t.Errorf("a rejected transfer left %d entries", n)
			}
			if n := scalar(t, `SELECT count(*) FROM idempotency_keys WHERE key = 'poor' AND status = 'failed'`); n != 1 {
				t.Errorf("expected one failed key row, got %d", n)
			}
			if got := balance(t, s, a, rub); got != 100 {
				t.Errorf("sender balance: got %d, want 100", got)
			}

			assertInvariants(t)
		})
	}
}

func TestUnknownAccountAndClosedCurrency(t *testing.T) {
	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	usdOnly := newAccount(t, s, false, "USD")
	mustTransfer(t, s, funding, a, domain.Money{Amount: 1000, Currency: rub})

	missing, err := domain.NewAccountID()
	if err != nil {
		t.Fatal(err)
	}

	if _, err := transfer(s, a, missing, domain.Money{Amount: 10, Currency: rub}, "to-nowhere"); !errors.Is(err, domain.ErrAccountNotFound) {
		t.Errorf("unknown account: got %v, want ErrAccountNotFound", err)
	}
	if _, err := transfer(s, a, usdOnly, domain.Money{Amount: 10, Currency: rub}, "wrong-currency"); !errors.Is(err, domain.ErrCurrencyNotOpen) {
		t.Errorf("closed currency: got %v, want ErrCurrencyNotOpen", err)
	}

	assertInvariants(t)
}

func TestConcurrentDebitsDoNotOverdraw(t *testing.T) {
	const (
		initial = 1000
		amount  = 100
		workers = 25
	)

	for _, strategy := range strategies {
		t.Run(string(strategy), func(t *testing.T) {
			s := newStore(t, strategy)
			funding := newAccount(t, s, true, rub)
			a := newAccount(t, s, false, rub)
			b := newAccount(t, s, false, rub)
			mustTransfer(t, s, funding, a, domain.Money{Amount: initial, Currency: rub})

			var (
				mu        sync.Mutex
				succeeded int
				rejected  int
				exhausted int
				other     []error
				wg        sync.WaitGroup
			)

			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					_, err := transfer(s, a, b, domain.Money{Amount: amount, Currency: rub},
						fmt.Sprintf("%s-race-%d", strategy, i))

					mu.Lock()
					defer mu.Unlock()
					switch {
					case err == nil:
						succeeded++
					case errors.Is(err, domain.ErrInsufficientFunds):
						rejected++
					case errors.Is(err, domain.ErrConflictRetriesExhausted):
						exhausted++
					default:
						other = append(other, err)
					}
				}(i)
			}
			wg.Wait()

			if len(other) > 0 {
				t.Fatalf("unexpected errors: %v", other)
			}

			left := balance(t, s, a, rub)
			if left < 0 {
				t.Fatalf("overdraft: sender balance is %d", left)
			}
			if got := int64(succeeded*amount) + left; got != initial {
				t.Errorf("money was created or lost: %d succeeded transfers + %d left = %d, want %d",
					succeeded, left, got, initial)
			}
			if got := balance(t, s, b, rub); got != int64(succeeded*amount) {
				t.Errorf("receiver got %d, want %d", got, succeeded*amount)
			}
			if succeeded+rejected+exhausted != workers {
				t.Errorf("accounted for %d of %d workers", succeeded+rejected+exhausted, workers)
			}

			// the chosen strategy must not give up on a hot account
			if strategy == postgres.Locking {
				if succeeded != initial/amount {
					t.Errorf("locking: %d transfers succeeded, want exactly %d", succeeded, initial/amount)
				}
				if exhausted != 0 {
					t.Errorf("locking: %d workers ran out of retries", exhausted)
				}
			}

			t.Logf("strategy=%s succeeded=%d rejected=%d exhausted=%d stats=%+v",
				strategy, succeeded, rejected, exhausted, s.Stats())

			assertInvariants(t)
		})
	}
}

// The chosen strategy must survive opposite transfers without deadlocking and
// without spending retries: the lock order makes a cycle impossible.
func TestCounterTransfersDoNotDeadlock(t *testing.T) {
	const (
		initial = 1000
		amount  = 10
		rounds  = 25
	)

	s := newStore(t, postgres.Locking)
	funding := newAccount(t, s, true, rub)
	a := newAccount(t, s, false, rub)
	b := newAccount(t, s, false, rub)
	mustTransfer(t, s, funding, a, domain.Money{Amount: initial, Currency: rub})
	mustTransfer(t, s, funding, b, domain.Money{Amount: initial, Currency: rub})

	var (
		mu   sync.Mutex
		fail []error
		wg   sync.WaitGroup
	)
	run := func(tag string, from, to domain.AccountID) {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			_, err := transfer(s, from, to, domain.Money{Amount: amount, Currency: rub},
				fmt.Sprintf("locking-%s-%d", tag, i))
			if err != nil {
				mu.Lock()
				fail = append(fail, err)
				mu.Unlock()
				return
			}
		}
	}

	wg.Add(2)
	go run("ab", a, b)
	go run("ba", b, a)
	wg.Wait()

	if len(fail) > 0 {
		t.Fatalf("counter transfers failed: %v", fail)
	}
	if got := balance(t, s, a, rub) + balance(t, s, b, rub); got != 2*initial {
		t.Errorf("sum of the two accounts is %d, want %d", got, 2*initial)
	}
	if stats := s.Stats(); stats.Exhausted != 0 || stats.Retries != 0 {
		t.Errorf("locking spent retries on counter transfers: %+v", stats)
	}

	assertInvariants(t)
}

// Same workload across all three strategies. The invariants must hold for every
// one of them; how many retries they burn is the measurement that picks a winner.
func TestStrategyComparisonUnderCounterTransfers(t *testing.T) {
	const (
		initial = 1000
		amount  = 10
		rounds  = 25
	)

	for _, strategy := range strategies {
		t.Run(string(strategy), func(t *testing.T) {
			s := newStore(t, strategy)
			funding := newAccount(t, s, true, rub)
			a := newAccount(t, s, false, rub)
			b := newAccount(t, s, false, rub)
			mustTransfer(t, s, funding, a, domain.Money{Amount: initial, Currency: rub})
			mustTransfer(t, s, funding, b, domain.Money{Amount: initial, Currency: rub})

			var (
				mu     sync.Mutex
				done   int
				gaveUp int
				other  []error
				wg     sync.WaitGroup
			)
			run := func(tag string, from, to domain.AccountID) {
				defer wg.Done()
				for i := 0; i < rounds; i++ {
					_, err := transfer(s, from, to, domain.Money{Amount: amount, Currency: rub},
						fmt.Sprintf("%s-%s-%d", strategy, tag, i))

					mu.Lock()
					switch {
					case err == nil:
						done++
					case errors.Is(err, domain.ErrConflictRetriesExhausted):
						gaveUp++
					default:
						other = append(other, err)
					}
					mu.Unlock()
				}
			}

			wg.Add(2)
			go run("ab", a, b)
			go run("ba", b, a)
			wg.Wait()

			if len(other) > 0 {
				t.Fatalf("unexpected errors: %v", other)
			}
			if done+gaveUp != 2*rounds {
				t.Errorf("accounted for %d of %d transfers", done+gaveUp, 2*rounds)
			}
			// a rejected transfer must leave no trace, whatever the strategy
			if got := balance(t, s, a, rub) + balance(t, s, b, rub); got != 2*initial {
				t.Errorf("sum of the two accounts is %d, want %d", got, 2*initial)
			}

			stats := s.Stats()
			t.Logf("strategy=%s completed=%d gave_up=%d conflicted=%d retries=%d",
				strategy, done, gaveUp, stats.ConflictedOperations, stats.Retries)

			assertInvariants(t)
		})
	}
}
