package domain

import "errors"

var (
	ErrInvalidCurrency   = errors.New("invalid currency")
	ErrCurrencyMismatch  = errors.New("currency mismatch")
	ErrOverflow          = errors.New("amount overflow")
	ErrNonPositiveAmount = errors.New("amount must be positive")

	ErrInvalidKind      = errors.New("invalid transaction kind")
	ErrInvalidDirection = errors.New("invalid direction")
	ErrZeroID           = errors.New("id must not be zero")
	ErrSameAccount      = errors.New("source and destination are the same")
	ErrTooFewEntries    = errors.New("transaction needs at least two entries")
	ErrSingleTarget     = errors.New("transaction needs at least two distinct account/currency pairs")
	ErrNotBalanced      = errors.New("transaction is not balanced")

	ErrAccountNotFound      = errors.New("account not found")
	ErrCurrencyNotOpen      = errors.New("currency is not open on account")
	ErrInsufficientFunds    = errors.New("insufficient funds")
	ErrDuplicateTransaction = errors.New("transaction already exists")
)
