package kafka

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/denagava/ledger/internal/outbox"
)

// Handler applies the event. Delivery is at-least-once, so the same event_id
// can arrive more than once; Handle reports false when it recognised a
// duplicate. Deduplication and the effect have to commit together, which is
// why that pairing lives in the handler and not here.
type Handler interface {
	Handle(ctx context.Context, msg outbox.Message) (bool, error)
}

type Consumer struct {
	client  *kgo.Client
	handler Handler
	log     *slog.Logger
}

func NewConsumer(brokers []string, topic, group string, handler Handler, log *slog.Logger) (*Consumer, error) {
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
	return &Consumer{client: client, handler: handler, log: log}, nil
}

type PollResult struct {
	Fetched    int
	Applied    int
	Duplicates int
}

// Poll handles one fetch. Offsets are committed only after every record was
// applied or recognised as a duplicate, so a failure replays instead of
// skipping.
func (c *Consumer) Poll(ctx context.Context) (PollResult, error) {
	var res PollResult

	fetches := c.client.PollFetches(ctx)
	if err := fetches.Err(); err != nil {
		// a bounded poll that times out means no records this round
		if errors.Is(err, context.Canceled) ||
			errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, kgo.ErrClientClosed) {
			return res, nil
		}
		return res, err
	}
	if fetches.NumRecords() == 0 {
		return res, nil
	}

	// Not committing is not enough to get a record again: the client cursor
	// moves forward on its own. Remember where this fetch started so a failure
	// can rewind to it.
	start := make(map[string]map[int32]kgo.EpochOffset)
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		first := p.Records[0]
		if start[p.Topic] == nil {
			start[p.Topic] = make(map[int32]kgo.EpochOffset)
		}
		start[p.Topic][p.Partition] = kgo.EpochOffset{
			Epoch:  first.LeaderEpoch,
			Offset: first.Offset,
		}
	})

	var iterErr error
	fetches.EachRecord(func(r *kgo.Record) {
		if iterErr != nil {
			return
		}
		res.Fetched++

		applied, err := c.handler.Handle(ctx, outbox.Message{
			EventID:      header(r, "event_id"),
			EventType:    header(r, "event_type"),
			PartitionKey: string(r.Key),
			Payload:      r.Value,
		})
		if err != nil {
			iterErr = err
			return
		}
		if applied {
			res.Applied++
			return
		}
		res.Duplicates++
	})
	if iterErr != nil {
		// the whole fetch comes back; the records that already succeeded are
		// recognised as duplicates instead of being applied twice
		c.client.SetOffsets(start)
		return res, iterErr
	}

	// the poll deadline must not cancel the commit, or already applied records
	// come back and only the dedup marker keeps the work from repeating
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := c.client.CommitUncommittedOffsets(commitCtx); err != nil {
		return res, err
	}
	return res, nil
}

func (c *Consumer) Run(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		res, err := c.Poll(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.log.Error("consumer poll failed", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		if res.Fetched > 0 {
			c.log.Debug("consumed", "fetched", res.Fetched,
				"applied", res.Applied, "duplicates", res.Duplicates)
		}
	}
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
