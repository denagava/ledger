package domain

import (
	"fmt"
	"sort"
	"time"
)

type Direction uint8

const (
	Debit Direction = iota + 1
	Credit
)

func (d Direction) Valid() bool { return d == Debit || d == Credit }

func (d Direction) String() string {
	switch d {
	case Debit:
		return "debit"
	case Credit:
		return "credit"
	default:
		return "unknown"
	}
}

func (d Direction) sign() int64 {
	if d == Credit {
		return -1
	}
	return 1
}

func ParseDirection(s string) (Direction, error) {
	switch s {
	case "debit":
		return Debit, nil
	case "credit":
		return Credit, nil
	default:
		return 0, fmt.Errorf("%w: %q", ErrInvalidDirection, s)
	}
}

type Kind string

const (
	KindTransfer   Kind = "transfer"
	KindDeposit    Kind = "deposit"
	KindWithdrawal Kind = "withdrawal"
	KindReversal   Kind = "reversal"
)

func (k Kind) Valid() bool {
	switch k {
	case KindTransfer, KindDeposit, KindWithdrawal, KindReversal:
		return true
	default:
		return false
	}
}

type Leg struct {
	AccountID AccountID
	Direction Direction
	Amount    Money
}

type Entry struct {
	Seq       int16
	AccountID AccountID
	Direction Direction
	Amount    Money
}

// Signed applies the debit = +, credit = - convention.
func (e Entry) Signed() Money {
	return Money{Amount: e.Amount.Amount * e.Direction.sign(), Currency: e.Amount.Currency}
}

type Transaction struct {
	ID        TransactionID
	Kind      Kind
	Reference string
	CreatedAt time.Time
	Entries   []Entry
}

type Delta struct {
	AccountID AccountID
	Currency  Currency
	Amount    int64
}

func NewTransaction(id TransactionID, kind Kind, ref string, at time.Time, legs []Leg) (*Transaction, error) {
	if id.IsZero() {
		return nil, ErrZeroID
	}
	if !kind.Valid() {
		return nil, fmt.Errorf("%w: %q", ErrInvalidKind, string(kind))
	}
	if len(legs) < 2 {
		return nil, fmt.Errorf("%w: got %d", ErrTooFewEntries, len(legs))
	}

	entries := make([]Entry, len(legs))
	for i, l := range legs {
		if l.AccountID.IsZero() {
			return nil, fmt.Errorf("leg %d: %w", i, ErrZeroID)
		}
		if !l.Direction.Valid() {
			return nil, fmt.Errorf("leg %d: %w: %d", i, ErrInvalidDirection, l.Direction)
		}
		if !l.Amount.Currency.Valid() {
			return nil, fmt.Errorf("leg %d: %w: %q", i, ErrInvalidCurrency, string(l.Amount.Currency))
		}
		if !l.Amount.IsPositive() {
			return nil, fmt.Errorf("leg %d: %w: %s", i, ErrNonPositiveAmount, l.Amount)
		}
		entries[i] = Entry{
			Seq:       int16(i + 1),
			AccountID: l.AccountID,
			Direction: l.Direction,
			Amount:    l.Amount,
		}
	}

	t := &Transaction{ID: id, Kind: kind, Reference: ref, CreatedAt: at.UTC(), Entries: entries}
	if err := t.validate(); err != nil {
		return nil, err
	}
	return t, nil
}

func NewTransfer(id TransactionID, from, to AccountID, amount Money, ref string, at time.Time) (*Transaction, error) {
	if from == to {
		return nil, ErrSameAccount
	}
	return NewTransaction(id, KindTransfer, ref, at, []Leg{
		{AccountID: to, Direction: Debit, Amount: amount},
		{AccountID: from, Direction: Credit, Amount: amount},
	})
}

func NewDeposit(id TransactionID, funding, to AccountID, amount Money, ref string, at time.Time) (*Transaction, error) {
	if funding == to {
		return nil, ErrSameAccount
	}
	return NewTransaction(id, KindDeposit, ref, at, []Leg{
		{AccountID: to, Direction: Debit, Amount: amount},
		{AccountID: funding, Direction: Credit, Amount: amount},
	})
}

func NewWithdrawal(id TransactionID, from, funding AccountID, amount Money, ref string, at time.Time) (*Transaction, error) {
	if from == funding {
		return nil, ErrSameAccount
	}
	return NewTransaction(id, KindWithdrawal, ref, at, []Leg{
		{AccountID: funding, Direction: Debit, Amount: amount},
		{AccountID: from, Direction: Credit, Amount: amount},
	})
}

type target struct {
	account  AccountID
	currency Currency
}

func (t *Transaction) validate() error {
	sums := make(map[Currency]Money)
	targets := make(map[target]struct{})

	for _, e := range t.Entries {
		cur := e.Amount.Currency
		sum, ok := sums[cur]
		if !ok {
			sum = Zero(cur)
		}
		next, err := sum.Add(e.Signed())
		if err != nil {
			return fmt.Errorf("entry %d: %w", e.Seq, err)
		}
		sums[cur] = next
		targets[target{e.AccountID, cur}] = struct{}{}
	}

	if len(targets) < 2 {
		return ErrSingleTarget
	}

	for _, cur := range sortedCurrencies(sums) {
		if sum := sums[cur]; !sum.IsZero() {
			return fmt.Errorf("%w: %s", ErrNotBalanced, sum)
		}
	}
	return nil
}

// Deltas folds the entries into one signed amount per (account, currency).
func (t *Transaction) Deltas() []Delta {
	acc := make(map[target]int64, len(t.Entries))
	for _, e := range t.Entries {
		k := target{e.AccountID, e.Amount.Currency}
		acc[k] += e.Signed().Amount
	}

	out := make([]Delta, 0, len(acc))
	for k, v := range acc {
		out = append(out, Delta{AccountID: k.account, Currency: k.currency, Amount: v})
	}
	// deterministic order keeps lock acquisition order stable across workers
	sort.Slice(out, func(i, j int) bool {
		if out[i].AccountID != out[j].AccountID {
			return out[i].AccountID.String() < out[j].AccountID.String()
		}
		return out[i].Currency < out[j].Currency
	})
	return out
}

func (t *Transaction) Currencies() []Currency {
	seen := make(map[Currency]Money, 1)
	for _, e := range t.Entries {
		seen[e.Amount.Currency] = Money{}
	}
	return sortedCurrencies(seen)
}

func sortedCurrencies(m map[Currency]Money) []Currency {
	out := make([]Currency, 0, len(m))
	for c := range m {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
