package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/denagava/ledger/internal/outbox"
)

type Publisher struct {
	client *kgo.Client
	topic  string
}

func NewPublisher(brokers []string, topic string) (*Publisher, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured")
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		// acks=all plus the idempotent producer: a retried produce does not
		// duplicate inside one broker session
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, err
	}
	return &Publisher{client: client, topic: topic}, nil
}

// Publish returns nil only if every record was acknowledged. A partial failure
// is an error, and the whole batch stays unpublished in the outbox: the
// consumer deduplicates the ones that did get through.
func (p *Publisher) Publish(ctx context.Context, msgs []outbox.Message) error {
	if len(msgs) == 0 {
		return nil
	}

	records := make([]*kgo.Record, len(msgs))
	for i, m := range msgs {
		records[i] = &kgo.Record{
			Topic: p.topic,
			Key:   []byte(m.PartitionKey),
			Value: m.Payload,
			Headers: []kgo.RecordHeader{
				{Key: "event_id", Value: []byte(m.EventID)},
				{Key: "event_type", Value: []byte(m.EventType)},
			},
		}
	}

	var errs []error
	for _, result := range p.client.ProduceSync(ctx, records...) {
		if result.Err != nil {
			errs = append(errs, fmt.Errorf("produce %s: %w", result.Record.Key, result.Err))
		}
	}
	return errors.Join(errs...)
}

func (p *Publisher) Close() error {
	p.client.Close()
	return nil
}

func (p *Publisher) Ping(ctx context.Context) error {
	return p.client.Ping(ctx)
}
