package domain

import (
	"errors"
	"testing"
	"time"
)

var (
	accA = mustAccount("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
	accB = mustAccount("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
	accF = mustAccount("ffffffff-ffff-4fff-8fff-ffffffffffff")
	txID = mustTx("11111111-1111-7111-8111-111111111111")
	at   = time.Date(2026, 10, 9, 12, 0, 0, 0, time.UTC)
	rub  = Money{1000, "RUB"}
)

func mustAccount(s string) AccountID {
	id, err := ParseAccountID(s)
	if err != nil {
		panic(err)
	}
	return id
}

func mustTx(s string) TransactionID {
	id, err := ParseTransactionID(s)
	if err != nil {
		panic(err)
	}
	return id
}

func TestNewTransfer(t *testing.T) {
	tx, err := NewTransfer(txID, accA, accB, rub, "order-1", at)
	if err != nil {
		t.Fatal(err)
	}

	if len(tx.Entries) != 2 {
		t.Fatalf("entries: got %d, want 2", len(tx.Entries))
	}
	if tx.Kind != KindTransfer {
		t.Errorf("kind: got %s", tx.Kind)
	}

	debit, credit := tx.Entries[0], tx.Entries[1]
	if debit.AccountID != accB || debit.Direction != Debit {
		t.Errorf("receiver must be debited, got %s %s", debit.AccountID, debit.Direction)
	}
	if credit.AccountID != accA || credit.Direction != Credit {
		t.Errorf("sender must be credited, got %s %s", credit.AccountID, credit.Direction)
	}
	if debit.Seq != 1 || credit.Seq != 2 {
		t.Errorf("seq: got %d, %d", debit.Seq, credit.Seq)
	}
	if got := debit.Signed().Amount; got != 1000 {
		t.Errorf("debit signed: got %d, want 1000", got)
	}
	if got := credit.Signed().Amount; got != -1000 {
		t.Errorf("credit signed: got %d, want -1000", got)
	}
}

func TestNewTransferRejects(t *testing.T) {
	tests := []struct {
		name     string
		id       TransactionID
		from, to AccountID
		amount   Money
		want     error
	}{
		{"same account", txID, accA, accA, rub, ErrSameAccount},
		{"zero amount", txID, accA, accB, Money{0, "RUB"}, ErrNonPositiveAmount},
		{"negative amount", txID, accA, accB, Money{-5, "RUB"}, ErrNonPositiveAmount},
		{"bad currency", txID, accA, accB, Money{100, "rub"}, ErrInvalidCurrency},
		{"zero tx id", TransactionID{}, accA, accB, rub, ErrZeroID},
		{"zero account", txID, AccountID{}, accB, rub, ErrZeroID},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewTransfer(tc.id, tc.from, tc.to, tc.amount, "", at)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestNewTransactionRejects(t *testing.T) {
	tests := []struct {
		name string
		kind Kind
		legs []Leg
		want error
	}{
		{
			"single leg",
			KindDeposit,
			[]Leg{{accA, Debit, rub}},
			ErrTooFewEntries,
		},
		{
			"unbalanced",
			KindTransfer,
			[]Leg{{accB, Debit, Money{1000, "RUB"}}, {accA, Credit, Money{999, "RUB"}}},
			ErrNotBalanced,
		},
		{
			"cross currency",
			KindTransfer,
			[]Leg{{accA, Debit, Money{100, "USD"}}, {accB, Credit, Money{9000, "RUB"}}},
			ErrNotBalanced,
		},
		{
			"same account and currency on both sides",
			KindTransfer,
			[]Leg{{accA, Debit, rub}, {accA, Credit, rub}},
			ErrSingleTarget,
		},
		{
			"unknown kind",
			Kind("airdrop"),
			[]Leg{{accB, Debit, rub}, {accA, Credit, rub}},
			ErrInvalidKind,
		},
		{
			"invalid direction",
			KindTransfer,
			[]Leg{{accB, Direction(9), rub}, {accA, Credit, rub}},
			ErrInvalidDirection,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewTransaction(txID, tc.kind, "", at, tc.legs)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestTransferWithFee(t *testing.T) {
	tx, err := NewTransaction(txID, KindTransfer, "with-fee", at, []Leg{
		{accA, Credit, Money{1000, "RUB"}},
		{accB, Debit, Money{950, "RUB"}},
		{accF, Debit, Money{50, "RUB"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	var sum int64
	for _, e := range tx.Entries {
		sum += e.Signed().Amount
	}
	if sum != 0 {
		t.Fatalf("sum: got %d, want 0", sum)
	}
}

func TestDeltas(t *testing.T) {
	tx, err := NewTransaction(txID, KindTransfer, "", at, []Leg{
		{accA, Credit, Money{1000, "RUB"}},
		{accB, Debit, Money{600, "RUB"}},
		{accB, Debit, Money{400, "RUB"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	got := tx.Deltas()
	want := []Delta{
		{accA, "RUB", -1000},
		{accB, "RUB", 1000},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d deltas, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("delta %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestDeltasAreOrdered(t *testing.T) {
	legs := []Leg{
		{accF, Credit, Money{300, "RUB"}},
		{accB, Debit, Money{100, "RUB"}},
		{accA, Debit, Money{200, "RUB"}},
	}
	tx, err := NewTransaction(txID, KindTransfer, "", at, legs)
	if err != nil {
		t.Fatal(err)
	}

	first := tx.Deltas()
	for i := 0; i < 50; i++ {
		next := tx.Deltas()
		for j := range first {
			if first[j] != next[j] {
				t.Fatalf("delta order is not stable at %d: %+v vs %+v", j, first, next)
			}
		}
	}
	for i := 1; i < len(first); i++ {
		if first[i-1].AccountID.String() >= first[i].AccountID.String() {
			t.Fatalf("deltas are not sorted: %+v", first)
		}
	}
}

func TestNewTransactionIDIsTimeOrdered(t *testing.T) {
	var prev string
	for i := 0; i < 1000; i++ {
		id, err := NewTransactionID()
		if err != nil {
			t.Fatal(err)
		}
		if got := id.String(); got <= prev {
			t.Fatalf("id %d is not greater than previous: %s <= %s", i, got, prev)
		} else {
			prev = got
		}
	}
}
