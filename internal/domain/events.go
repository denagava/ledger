package domain

import (
	"database/sql/driver"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type EventType string

const (
	EventTransferCompleted EventType = "ledger.transfer.completed"
)

const AggregateTransaction = "transaction"

type EventID uuid.UUID

func NewEventID() (EventID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return EventID{}, err
	}
	return EventID(id), nil
}

func ParseEventID(s string) (EventID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return EventID{}, err
	}
	return EventID(id), nil
}

func (id EventID) String() string { return uuid.UUID(id).String() }
func (id EventID) IsZero() bool   { return uuid.UUID(id) == uuid.Nil }

func (id EventID) Value() (driver.Value, error) { return uuid.UUID(id).Value() }

func (id *EventID) Scan(src any) error {
	var u uuid.UUID
	if err := u.Scan(src); err != nil {
		return err
	}
	*id = EventID(u)
	return nil
}

type Event struct {
	ID            EventID
	Type          EventType
	AggregateType string
	AggregateID   string
	PartitionKey  string
	OccurredAt    time.Time
	Payload       []byte
}

type EventEntry struct {
	Seq       int16  `json:"seq"`
	AccountID string `json:"account_id"`
	Direction string `json:"direction"`
	Units     int64  `json:"units"`
	Currency  string `json:"currency"`
}

type TransferCompletedPayload struct {
	EventID       string       `json:"event_id"`
	EventType     string       `json:"event_type"`
	OccurredAt    time.Time    `json:"occurred_at"`
	TransactionID string       `json:"transaction_id"`
	Kind          string       `json:"kind"`
	Reference     string       `json:"reference,omitempty"`
	Entries       []EventEntry `json:"entries"`
}

// NewTransferCompleted builds the event for a transaction that is about to be
// committed. The partition key is the transaction, not an account: a transfer
// touches two accounts and one key cannot order both.
func NewTransferCompleted(id EventID, t *Transaction) (Event, error) {
	if id.IsZero() {
		return Event{}, ErrZeroID
	}

	entries := make([]EventEntry, len(t.Entries))
	for i, e := range t.Entries {
		entries[i] = EventEntry{
			Seq:       e.Seq,
			AccountID: e.AccountID.String(),
			Direction: e.Direction.String(),
			Units:     e.Amount.Amount,
			Currency:  string(e.Amount.Currency),
		}
	}

	payload, err := json.Marshal(TransferCompletedPayload{
		EventID:       id.String(),
		EventType:     string(EventTransferCompleted),
		OccurredAt:    t.CreatedAt,
		TransactionID: t.ID.String(),
		Kind:          string(t.Kind),
		Reference:     t.Reference,
		Entries:       entries,
	})
	if err != nil {
		return Event{}, err
	}

	return Event{
		ID:            id,
		Type:          EventTransferCompleted,
		AggregateType: AggregateTransaction,
		AggregateID:   t.ID.String(),
		PartitionKey:  t.ID.String(),
		OccurredAt:    t.CreatedAt,
		Payload:       payload,
	}, nil
}
