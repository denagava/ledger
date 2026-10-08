package domain

import (
	"database/sql/driver"

	"github.com/google/uuid"
)

type (
	AccountID     uuid.UUID
	TransactionID uuid.UUID
)

// NewTransactionID returns a UUIDv7: time-ordered, so it keeps the primary key
// index append-only and works as a pagination cursor.
func NewTransactionID() (TransactionID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return TransactionID{}, err
	}
	return TransactionID(id), nil
}

func NewAccountID() (AccountID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return AccountID{}, err
	}
	return AccountID(id), nil
}

func ParseAccountID(s string) (AccountID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return AccountID{}, err
	}
	return AccountID(id), nil
}

func ParseTransactionID(s string) (TransactionID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return TransactionID{}, err
	}
	return TransactionID(id), nil
}

func (id AccountID) String() string { return uuid.UUID(id).String() }
func (id AccountID) IsZero() bool   { return uuid.UUID(id) == uuid.Nil }

func (id AccountID) Value() (driver.Value, error) { return uuid.UUID(id).Value() }

func (id *AccountID) Scan(src any) error {
	var u uuid.UUID
	if err := u.Scan(src); err != nil {
		return err
	}
	*id = AccountID(u)
	return nil
}

func (id TransactionID) String() string { return uuid.UUID(id).String() }
func (id TransactionID) IsZero() bool   { return uuid.UUID(id) == uuid.Nil }

func (id TransactionID) Value() (driver.Value, error) { return uuid.UUID(id).Value() }

func (id *TransactionID) Scan(src any) error {
	var u uuid.UUID
	if err := u.Scan(src); err != nil {
		return err
	}
	*id = TransactionID(u)
	return nil
}
