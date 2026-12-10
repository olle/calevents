package emit

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"

	"cloud.google.com/go/pubsub"
	"google.golang.org/api/option"

	"calevents/internal/diff"
	"calevents/internal/report"
)

// PubSubOptions configures the Google Cloud Pub/Sub bridge.
type PubSubOptions struct {
	// Project is the GCP project ID. Empty disables the bridge.
	Project string
	// Topic is the target topic. It must already exist.
	Topic string
	// OrderingKey optionally sets a message ordering key. Leave empty to let
	// Pub/Sub order messages arbitrarily.
	OrderingKey string
	// CredentialsFile optionally points at a service account JSON key. When
	// empty, Application Default Credentials are used.
	CredentialsFile string
	Logger          *slog.Logger
}

// PubSub bridges changes (and stats summaries) to a Google Cloud Pub/Sub topic.
//
// The client is created lazily on first use and re-created after failures.
// Emit errors are surfaced to the poller so it keeps its state unadvanced and
// retries on the next poll (at-least-once).
type PubSub struct {
	opts   PubSubOptions
	logger *slog.Logger

	mu     sync.Mutex
	client *pubsub.Client
	topic  *pubsub.Topic
}

// NewPubSub returns an emitter according to opts. The client is created on the
// first publish, not here.
func NewPubSub(opts PubSubOptions) *PubSub {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &PubSub{opts: opts, logger: opts.Logger}
}

// Publish publishes each change as its own JSON message.
func (p *PubSub) Publish(ctx context.Context, changes []diff.Change) error {
	if len(changes) == 0 {
		return nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.ensure(ctx); err != nil {
		return err
	}

	results := make([]*pubsub.PublishResult, 0, len(changes))
	for _, c := range changes {
		body, err := json.Marshal(c)
		if err != nil {
			return fmt.Errorf("marshal change: %w", err)
		}
		results = append(results, p.topic.Publish(ctx, p.message(body, map[string]string{
			"type":     string(c.Type),
			"event_id": c.Event.ID,
		})))
	}
	return p.await(ctx, results, "change")
}

// PublishSummary publishes an aggregate stats summary as a single JSON message.
func (p *PubSub) PublishSummary(ctx context.Context, summary report.Summary) error {
	if summary.Total == 0 {
		return nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.ensure(ctx); err != nil {
		return err
	}

	body, err := json.Marshal(summary)
	if err != nil {
		return fmt.Errorf("marshal summary: %w", err)
	}
	result := p.topic.Publish(ctx, p.message(body, map[string]string{"type": report.ModeStats}))
	return p.await(ctx, []*pubsub.PublishResult{result}, "summary")
}

// Close flushes pending messages and releases the Pub/Sub client.
func (p *PubSub) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reset()
	return nil
}

// message builds a Pub/Sub message, applying the configured ordering key.
func (p *PubSub) message(data []byte, attributes map[string]string) *pubsub.Message {
	msg := &pubsub.Message{Data: data, Attributes: attributes}
	if p.opts.OrderingKey != "" {
		msg.OrderingKey = p.opts.OrderingKey
	}
	return msg
}

// await waits for every publish result. Callers must hold p.mu.
func (p *PubSub) await(ctx context.Context, results []*pubsub.PublishResult, kind string) error {
	for _, r := range results {
		if _, err := r.Get(ctx); err != nil {
			p.reset()
			return fmt.Errorf("publish pubsub %s: %w", kind, err)
		}
	}
	return nil
}

// ensure creates the client and topic reference when needed. Callers must hold
// p.mu.
func (p *PubSub) ensure(ctx context.Context) error {
	if p.client != nil && p.topic != nil {
		return nil
	}

	var opts []option.ClientOption
	if p.opts.CredentialsFile != "" {
		opts = append(opts, option.WithCredentialsFile(p.opts.CredentialsFile))
	}
	client, err := pubsub.NewClient(ctx, p.opts.Project, opts...)
	if err != nil {
		return fmt.Errorf("create pubsub client: %w", err)
	}
	topic := client.Topic(p.opts.Topic)
	if p.opts.OrderingKey != "" {
		topic.EnableMessageOrdering = true
	}

	p.client, p.topic = client, topic
	p.logger.Debug("pubsub connected", "project", p.opts.Project, "topic", p.opts.Topic)
	return nil
}

// reset flushes pending publishes and closes the client. Callers must hold
// p.mu.
func (p *PubSub) reset() {
	if p.topic != nil {
		p.topic.Stop()
		p.topic = nil
	}
	if p.client != nil {
		_ = p.client.Close()
		p.client = nil
	}
}
