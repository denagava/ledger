package domain

import (
	"math"
	"testing"
)

func TestMoneyFormat(t *testing.T) {
	tests := []struct {
		name string
		m    Money
		want string
	}{
		{"rub", Money{1000, "RUB"}, "10.00"},
		{"rub negative", Money{-12345, "RUB"}, "-123.45"},
		{"rub sub unit", Money{5, "RUB"}, "0.05"},
		{"rub zero", Money{0, "RUB"}, "0.00"},
		{"rub one minor", Money{-1, "RUB"}, "-0.01"},
		{"jpy has no minor units", Money{1000, "JPY"}, "1000"},
		{"kwd has three", Money{1234, "KWD"}, "1.234"},
		{"unknown currency falls back", Money{100, "XYZ"}, "100"},
		{"min int64 does not overflow", Money{math.MinInt64, "RUB"}, "-92233720368547758.08"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.m.Format(); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCurrencyExponent(t *testing.T) {
	if e, ok := Currency("RUB").Exponent(); !ok || e != 2 {
		t.Errorf("RUB: got %d %v", e, ok)
	}
	if e, ok := Currency("JPY").Exponent(); !ok || e != 0 {
		t.Errorf("JPY: got %d %v", e, ok)
	}
	if _, ok := Currency("XYZ").Exponent(); ok {
		t.Error("XYZ must be unknown")
	}
	if Currency("rub").Known() {
		t.Error("lowercase must not be known")
	}
}

func TestKnownCurrenciesIsACopy(t *testing.T) {
	got := KnownCurrencies()
	got["RUB"] = 99
	if e, _ := Currency("RUB").Exponent(); e != 2 {
		t.Fatalf("registry was mutated through the copy: RUB exponent is %d", e)
	}
}
