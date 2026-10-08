package domain

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"
)

type TransferCommand struct {
	TransactionID  TransactionID
	IdempotencyKey string
	From           AccountID
	To             AccountID
	Amount         Money
	Reference      string
	At             time.Time
}

func (c TransferCommand) Validate() error {
	if c.IdempotencyKey == "" {
		return ErrMissingIdempotencyKey
	}
	if len(c.IdempotencyKey) > MaxIdempotencyKeyLen {
		return fmt.Errorf("%w: %d bytes", ErrIdempotencyKeyTooLong, len(c.IdempotencyKey))
	}
	_, err := c.Transaction()
	return err
}

func (c TransferCommand) Transaction() (*Transaction, error) {
	return NewTransfer(c.TransactionID, c.From, c.To, c.Amount, c.Reference, c.At)
}

// Hash covers the fields that define the operation. TransactionID and At are
// excluded: they differ on every attempt, and a retry must hash the same.
func (c TransferCommand) Hash() [32]byte {
	return sha256.Sum256([]byte(fmt.Sprintf("transfer\x00%s\x00%s\x00%d\x00%s\x00%s",
		c.From, c.To, c.Amount.Amount, c.Amount.Currency, c.Reference)))
}

type TransferResult struct {
	Transaction *Transaction
	Replayed    bool
}

type EntryQuery struct {
	AccountID AccountID
	Currency  Currency
	Limit     int
	BeforeID  int64
}

type AccountEntry struct {
	ID            int64
	TransactionID TransactionID
	Seq           int16
	AccountID     AccountID
	Direction     Direction
	Amount        Money
	CreatedAt     time.Time
}

type EntryPage struct {
	Entries []AccountEntry
	HasMore bool
}

type Ledger interface {
	Transfer(ctx context.Context, cmd TransferCommand) (TransferResult, error)
	Transaction(ctx context.Context, id TransactionID) (*Transaction, error)
	Balance(ctx context.Context, id AccountID, currency Currency) (Money, error)
	Entries(ctx context.Context, q EntryQuery) (EntryPage, error)
}

const (
	MaxIdempotencyKeyLen = 255
	DefaultEntryPageSize = 50
	MaxEntryPageSize     = 500
)
