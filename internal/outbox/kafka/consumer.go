package kafka

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/denagava/ledger/internal/outbox"
)

// Deduper answers whether this consumer still has to handle the event.
// At-least-once delivery means the same event_id can arrive more than once.
type Deduper interface {
	MarkProcessed(ctx context.Context, consumer, eventID string) (bool, error)
}

type Handler func(ctx context.Context, msg outbox.Message) error

type Consumer struct {
	client *kgo.Client
	name   string
	dedup  Deduper
	log    *slog.Logger
}

func NewConsumer(brokers []string, topic, group, name string, dedup Deduper, log *slog.Logger) (*Consumer, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, err
	}
	return &Consumer{client: client, name: name, dedup: dedup, log: log}, nil
}

// Poll handles one fetch. Offsets are committed only after every record in the
// fetch was handled or skipped, so a crash replays instead of skipping.
func (c *Consumer) Poll(ctx context.Context, handle Handler) (int, error) {
	fetches := c.client.PollFetches(ctx)
	if err := fetches.Err(); err != nil {
		// a bounded poll that times out means no records this round
		if errors.Is(err, context.Canceled) ||
			errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, kgo.ErrClientClosed) {
			return 0, nil
		}
		return 0, err
	}
	if fetches.NumRecords() == 0 {
		return 0, nil
	}

	handled := 0
	var iterErr error
	fetches.EachRecord(func(r *kgo.Record) {
		if iterErr != nil {
			return
		}
		msg := outbox.Message{
			EventID:      header(r, "event_id"),
			EventType:    header(r, "event_type"),
			PartitionKey: string(r.Key),
			Payload:      r.Value,
		}

		fresh, err := c.dedup.MarkProcessed(ctx, c.name, msg.EventID)
		if err != nil {
			iterErr = err
			return
		}
		if !fresh {
			c.log.Debug("duplicate event skipped", "consumer", c.name, "event_id", msg.EventID)
			return
		}
		if err := handle(ctx, msg); err != nil {
			iterErr = err
			return
		}
		handled++
	})
	if iterErr != nil {
		return handled, iterErr
	}

	// the poll deadline must not cancel the commit: without it the same records
	// come back and only the dedup table stops the work from repeating
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := c.client.CommitUncommittedOffsets(commitCtx); err != nil {
		return handled, err
	}
	return handled, nil
}

func (c *Consumer) Close() { c.client.Close() }

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}
