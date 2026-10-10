package outbox

import (
	"context"
	"errors"
	"time"
)

type Message struct {
	EventID      string
	EventType    string
	PartitionKey string
	Payload      []byte
}

type Publisher interface {
	Publish(ctx context.Context, msgs []Message) error
	Close() error
}

// Store claims unpublished rows, hands them to send and marks them published
// only if send returned nil. Claim, send and mark live in one transaction, so
// a crash anywhere leaves the rows pending instead of silently dropping them.
type Store interface {
	Dispatch(ctx context.Context, limit, maxAttempts int, send func(context.Context, []Message) error) (int, error)
	DeletePublishedBefore(ctx context.Context, cutoff time.Time) (int64, error)
	OutboxBacklog(ctx context.Context, maxAttempts int) (pending, stuck int64, err error)
}

type Config struct {
	Interval     time.Duration
	BatchSize    int
	MaxAttempts  int
	Retention    time.Duration
	CleanupEvery time.Duration
}

func (c Config) withDefaults() Config {
	if c.Interval <= 0 {
		c.Interval = 200 * time.Millisecond
	}
	if c.BatchSize < 1 {
		c.BatchSize = 100
	}
	if c.MaxAttempts < 1 {
		c.MaxAttempts = 10
	}
	if c.Retention <= 0 {
		c.Retention = 48 * time.Hour
	}
	if c.CleanupEvery <= 0 {
		c.CleanupEvery = time.Hour
	}
	return c
}

var ErrPublisherClosed = errors.New("publisher is closed")
