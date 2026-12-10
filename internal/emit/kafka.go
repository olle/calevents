package emit

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"

	"calevents/internal/diff"
	"calevents/internal/report"
)

// KafkaOptions configures the Kafka bridge.
type KafkaOptions struct {
	// Brokers is the bootstrap server list (host:port). Empty disables the
	// bridge.
	Brokers []string
	// Topic is the target topic. It must already exist.
	Topic string
	// ClientID is sent to the brokers to identify this producer.
	ClientID string
	// Username and Password enable SASL/PLAIN authentication when set.
	Username string
	Password string
	// TLS enables TLS for the broker connections.
	TLS    bool
	Logger *slog.Logger
}

// Kafka bridges changes (and stats summaries) to a Kafka topic.
//
// The writer is created lazily on first use and re-created after failures.
// Emit errors are surfaced to the poller so it keeps its state unadvanced and
// retries on the next poll (at-least-once).
type Kafka struct {
	opts   KafkaOptions
	logger *slog.Logger

	mu     sync.Mutex
	writer *kafka.Writer
}

// NewKafka returns an emitter according to opts. The writer connects on the
// first publish, not here.
func NewKafka(opts KafkaOptions) *Kafka {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Kafka{opts: opts, logger: opts.Logger}
}

// Publish publishes each change as its own JSON message.
func (k *Kafka) Publish(ctx context.Context, changes []diff.Change) error {
	if len(changes) == 0 {
		return nil
	}

	k.mu.Lock()
	defer k.mu.Unlock()

	if err := k.ensure(); err != nil {
		return err
	}

	messages := make([]kafka.Message, 0, len(changes))
	for _, c := range changes {
		body, err := json.Marshal(c)
		if err != nil {
			return fmt.Errorf("marshal change: %w", err)
		}
		messages = append(messages, kafka.Message{
			// Key by calendar so changes for the same calendar land on the
			// same partition and stay ordered.
			Key:   []byte(c.Event.Calendar),
			Value: body,
			Time:  c.DetectedAt,
			Headers: []kafka.Header{
				{Key: "type", Value: []byte(string(c.Type))},
				{Key: "event_id", Value: []byte(c.Event.ID)},
				{Key: "poll_id", Value: []byte(c.PollID)},
			},
		})
	}
	if err := k.writer.WriteMessages(ctx, messages...); err != nil {
		k.reset()
		return fmt.Errorf("publish kafka change: %w", err)
	}
	return nil
}

// PublishSummary publishes an aggregate stats summary as a single JSON message.
func (k *Kafka) PublishSummary(ctx context.Context, summary report.Summary) error {
	if summary.Total == 0 {
		return nil
	}

	k.mu.Lock()
	defer k.mu.Unlock()

	if err := k.ensure(); err != nil {
		return err
	}

	body, err := json.Marshal(summary)
	if err != nil {
		return fmt.Errorf("marshal summary: %w", err)
	}
	message := kafka.Message{
		Key:   []byte(summary.PollID),
		Value: body,
		Time:  summary.DetectedAt,
		Headers: []kafka.Header{
			{Key: "type", Value: []byte(report.ModeStats)},
			{Key: "poll_id", Value: []byte(summary.PollID)},
		},
	}
	if err := k.writer.WriteMessages(ctx, message); err != nil {
		k.reset()
		return fmt.Errorf("publish kafka summary: %w", err)
	}
	return nil
}

// Close flushes pending messages and releases the writer.
func (k *Kafka) Close() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.reset()
	return nil
}

// ensure creates the writer when needed. Callers must hold k.mu.
func (k *Kafka) ensure() error {
	if k.writer != nil {
		return nil
	}

	transport := &kafka.Transport{ClientID: k.opts.ClientID}
	if k.opts.TLS {
		transport.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if k.opts.Username != "" {
		transport.SASL = plain.Mechanism{Username: k.opts.Username, Password: k.opts.Password}
	}

	k.writer = &kafka.Writer{
		Addr:         kafka.TCP(k.opts.Brokers...),
		Topic:        k.opts.Topic,
		Balancer:     &kafka.Hash{},
		RequiredAcks: kafka.RequireAll,
		Transport:    transport,
	}
	k.logger.Debug("kafka writer created",
		"brokers", k.opts.Brokers,
		"topic", k.opts.Topic,
		"client_id", k.opts.ClientID,
	)
	return nil
}

// reset flushes pending publishes and closes the writer. Callers must hold
// k.mu.
func (k *Kafka) reset() {
	if k.writer != nil {
		_ = k.writer.Close()
		k.writer = nil
	}
}
