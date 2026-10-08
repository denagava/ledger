package domain

import (
	"strconv"
	"strings"
)

// ISO-4217 minor unit exponents. The currencies table in Postgres must agree
// with this map; the service checks that on startup.
var exponents = map[Currency]int32{
	"AED": 2, "AUD": 2, "BHD": 3, "BRL": 2, "CAD": 2, "CHF": 2, "CNY": 2,
	"CZK": 2, "DKK": 2, "EUR": 2, "GBP": 2, "HKD": 2, "HUF": 2, "IDR": 2,
	"ILS": 2, "INR": 2, "ISK": 0, "JOD": 3, "JPY": 0, "KRW": 0, "KWD": 3,
	"KZT": 2, "MXN": 2, "MYR": 2, "NOK": 2, "NZD": 2, "OMR": 3, "PLN": 2,
	"RON": 2, "RUB": 2, "SEK": 2, "SGD": 2, "THB": 2, "TND": 3, "TRY": 2,
	"TWD": 2, "UAH": 2, "USD": 2, "UZS": 2, "VND": 0, "ZAR": 2,
}

func (c Currency) Exponent() (int32, bool) {
	e, ok := exponents[c]
	return e, ok
}

func (c Currency) Known() bool {
	_, ok := exponents[c]
	return ok
}

func KnownCurrencies() map[Currency]int32 {
	out := make(map[Currency]int32, len(exponents))
	for c, e := range exponents {
		out[c] = e
	}
	return out
}

// Format renders minor units in major units: 1000 RUB -> "10.00", 1000 JPY -> "1000".
// An unknown currency falls back to minor units.
func (m Money) Format() string {
	exp, ok := m.Currency.Exponent()
	if !ok || exp == 0 {
		return strconv.FormatInt(m.Amount, 10)
	}

	var u uint64
	if m.Amount < 0 {
		u = uint64(-(m.Amount + 1)) + 1
	} else {
		u = uint64(m.Amount)
	}

	digits := strconv.FormatUint(u, 10)
	if pad := int(exp) + 1 - len(digits); pad > 0 {
		digits = strings.Repeat("0", pad) + digits
	}
	split := len(digits) - int(exp)

	var b strings.Builder
	if m.Amount < 0 {
		b.WriteByte('-')
	}
	b.WriteString(digits[:split])
	b.WriteByte('.')
	b.WriteString(digits[split:])
	return b.String()
}
