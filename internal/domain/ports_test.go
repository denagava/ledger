package domain

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func baseCommand() TransferCommand {
	return TransferCommand{
		TransactionID:  txID,
		IdempotencyKey: "key-1",
		From:           accA,
		To:             accB,
		Amount:         Money{1000, "RUB"},
		Reference:      "order-7",
		At:             at,
	}
}

func TestTransferCommandHashIgnoresPerAttemptFields(t *testing.T) {
	first := baseCommand()

	retry := baseCommand()
	other, err := NewTransactionID()
	if err != nil {
		t.Fatal(err)
	}
	retry.TransactionID = other
	retry.At = at.Add(time.Hour)

	if first.Hash() != retry.Hash() {
		t.Fatal("a retry must hash the same as the first attempt")
	}
}

func TestTransferCommandHashCoversTheOperation(t *testing.T) {
	base := baseCommand()

	tests := []struct {
		name  string
		apply func(*TransferCommand)
	}{
		{"amount", func(c *TransferCommand) { c.Amount = Money{1001, "RUB"} }},
		{"currency", func(c *TransferCommand) { c.Amount = Money{1000, "USD"} }},
		{"from", func(c *TransferCommand) { c.From = accF }},
		{"to", func(c *TransferCommand) { c.To = accF }},
		{"reference", func(c *TransferCommand) { c.Reference = "order-8" }},
		{"swapped direction", func(c *TransferCommand) { c.From, c.To = c.To, c.From }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			changed := baseCommand()
			tc.apply(&changed)
			if changed.Hash() == base.Hash() {
				t.Fatalf("%s does not change the hash", tc.name)
			}
		})
	}
}

func TestTransferCommandValidate(t *testing.T) {
	tests := []struct {
		name  string
		apply func(*TransferCommand)
		want  error
	}{
		{"ok", func(*TransferCommand) {}, nil},
		{"no key", func(c *TransferCommand) { c.IdempotencyKey = "" }, ErrMissingIdempotencyKey},
		{"long key", func(c *TransferCommand) {
			c.IdempotencyKey = strings.Repeat("x", MaxIdempotencyKeyLen+1)
		}, ErrIdempotencyKeyTooLong},
		{"same account", func(c *TransferCommand) { c.To = c.From }, ErrSameAccount},
		{"zero amount", func(c *TransferCommand) { c.Amount = Money{0, "RUB"} }, ErrNonPositiveAmount},
		{"bad currency", func(c *TransferCommand) { c.Amount = Money{10, "rub"} }, ErrInvalidCurrency},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd := baseCommand()
			tc.apply(&cmd)
			if err := cmd.Validate(); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}
