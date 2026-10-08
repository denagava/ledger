package domain

import (
	"errors"
	"math"
	"testing"
)

func TestNewMoney(t *testing.T) {
	tests := []struct {
		name     string
		amount   int64
		currency Currency
		want     error
	}{
		{"ok", 100, "RUB", nil},
		{"zero", 0, "USD", nil},
		{"negative", -100, "USD", nil},
		{"lowercase", 100, "rub", ErrInvalidCurrency},
		{"two letters", 100, "RU", ErrInvalidCurrency},
		{"empty", 100, "", ErrInvalidCurrency},
		{"min int64", math.MinInt64, "RUB", ErrOverflow},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewMoney(tc.amount, tc.currency)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestMoneyAdd(t *testing.T) {
	tests := []struct {
		name string
		a, b Money
		want int64
		err  error
	}{
		{"same currency", Money{100, "RUB"}, Money{50, "RUB"}, 150, nil},
		{"negative", Money{100, "RUB"}, Money{-150, "RUB"}, -50, nil},
		{"to zero", Money{100, "RUB"}, Money{-100, "RUB"}, 0, nil},
		{"mismatch", Money{100, "RUB"}, Money{50, "USD"}, 0, ErrCurrencyMismatch},
		{"overflow up", Money{math.MaxInt64, "RUB"}, Money{1, "RUB"}, 0, ErrOverflow},
		{"overflow down", Money{math.MinInt64 + 1, "RUB"}, Money{-2, "RUB"}, 0, ErrOverflow},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.a.Add(tc.b)
			if !errors.Is(err, tc.err) {
				t.Fatalf("err: got %v, want %v", err, tc.err)
			}
			if err != nil {
				return
			}
			if got.Amount != tc.want {
				t.Fatalf("amount: got %d, want %d", got.Amount, tc.want)
			}
			if got.Currency != tc.a.Currency {
				t.Fatalf("currency: got %s, want %s", got.Currency, tc.a.Currency)
			}
		})
	}
}

func TestMoneySubAndNeg(t *testing.T) {
	a := Money{100, "RUB"}

	got, err := a.Sub(Money{30, "RUB"})
	if err != nil || got.Amount != 70 {
		t.Fatalf("sub: got %v %v, want 70", got, err)
	}

	if n := a.Neg(); n.Amount != -100 || n.Currency != "RUB" {
		t.Fatalf("neg: got %v", n)
	}

	if _, err := a.Sub(Money{1, "USD"}); !errors.Is(err, ErrCurrencyMismatch) {
		t.Fatalf("sub across currencies: got %v", err)
	}
}

func TestMoneyPredicates(t *testing.T) {
	if !Zero("RUB").IsZero() {
		t.Error("Zero is not zero")
	}
	if !(Money{1, "RUB"}).IsPositive() {
		t.Error("1 is not positive")
	}
	if !(Money{-1, "RUB"}).IsNegative() {
		t.Error("-1 is not negative")
	}
	if got := (Money{-50, "RUB"}).String(); got != "-50 RUB" {
		t.Errorf("String: got %q", got)
	}
}
