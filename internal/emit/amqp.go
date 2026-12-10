package emit

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"

	"github.com/rabbitmq/amqp091-go"

	"calevents/internal/diff"
	"calevents/internal/report"
)

// AMQPOptions configures the AMQP bridge.
type AMQPOptions struct {
	// URL is the AMQP 0-9-1 connection string, e.g.
	// amqp://guest:guest@localhost:5672/ or amqps://user:pass@host:5671/.
	URL string
	// Exchange is the target exchange. Empty means the default exchange, which
	// routes directly to the queue named by Queue.
	Exchange string
	// RoutingKey is the routing key used with a non-default Exchange. Empty
	// falls back to Queue.
	RoutingKey string
	// Queue is the destination queue. With the default exchange it is also the
	// routing key.
	Queue string
	// DeclareQueue declares Queue (and, for a non-default Exchange, binds it)
	// on connect.
	DeclareQueue bool
	// Durable controls whether the declared queue survives broker restarts.
	Durable bool
	// Persistent marks published messages as persistent (delivery mode 2) so
	// they survive broker restarts when stored in a durable queue.
	Persistent bool
	Logger     *slog.Logger
}

// AMQP bridges changes (and stats summaries) to RabbitMQ over AMQP 0-9-1.
//
// The connection is established lazily on first use and re-established
// automatically after failures. Emit errors are surfaced to the poller so it
// keeps its state unadvanced and retries on the next poll (at-least-once).
type AMQP struct {
	opts   AMQPOptions
	logger *slog.Logger

	mu   sync.Mutex
	conn *amqp091.Connection
	ch   *amqp091.Channel
}

// NewAMQP returns an emitter according to opts. The connection is opened on the
// first publish, not here.
func NewAMQP(opts AMQPOptions) *AMQP {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &AMQP{opts: opts, logger: opts.Logger}
}

// Publish publishes each change as its own JSON message.
func (a *AMQP) Publish(ctx context.Context, changes []diff.Change) error {
	if len(changes) == 0 {
		return nil
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if err := a.ensure(); err != nil {
		return err
	}

	for _, c := range changes {
		body, err := json.Marshal(c)
		if err != nil {
			return fmt.Errorf("marshal change: %w", err)
		}
		pub := amqp091.Publishing{
			ContentType:  "application/json",
			DeliveryMode: a.deliveryMode(),
			Timestamp:    c.DetectedAt,
			Type:         string(c.Type),
			MessageId:    c.PollID + ":" + c.Event.ID,
			Body:         body,
		}
		if err := a.ch.PublishWithContext(ctx, a.opts.Exchange, a.routingKey(), false, false, pub); err != nil {
			a.reset()
			return fmt.Errorf("publish change: %w", err)
		}
	}
	return nil
}

// PublishSummary publishes an aggregate stats summary as a single JSON message.
func (a *AMQP) PublishSummary(ctx context.Context, summary report.Summary) error {
	if summary.Total == 0 {
		return nil
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if err := a.ensure(); err != nil {
		return err
	}

	body, err := json.Marshal(summary)
	if err != nil {
		return fmt.Errorf("marshal summary: %w", err)
	}
	pub := amqp091.Publishing{
		ContentType:  "application/json",
		DeliveryMode: a.deliveryMode(),
		Timestamp:    summary.DetectedAt,
		Type:         report.ModeStats,
		MessageId:    summary.PollID,
		Body:         body,
	}
	if err := a.ch.PublishWithContext(ctx, a.opts.Exchange, a.routingKey(), false, false, pub); err != nil {
		a.reset()
		return fmt.Errorf("publish summary: %w", err)
	}
	return nil
}

// Close releases the AMQP connection.
func (a *AMQP) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reset()
	return nil
}

func (a *AMQP) deliveryMode() uint8 {
	if a.opts.Persistent {
		return amqp091.Persistent
	}
	return amqp091.Transient
}

// routingKey returns the key used for publishing. The default exchange always
// routes by queue name, so Queue wins in that case.
func (a *AMQP) routingKey() string {
	if a.opts.Exchange == "" || a.opts.RoutingKey == "" {
		return a.opts.Queue
	}
	return a.opts.RoutingKey
}

// ensure connects, declares the queue, and binds it when needed. Callers must
// hold a.mu.
func (a *AMQP) ensure() error {
	if a.conn != nil && !a.conn.IsClosed() && a.ch != nil && !a.ch.IsClosed() {
		return nil
	}
	a.reset()

	conn, err := amqp091.Dial(a.opts.URL)
	if err != nil {
		return fmt.Errorf("connect amqp: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("open amqp channel: %w", err)
	}
	if err := a.setup(ch); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return err
	}

	a.conn, a.ch = conn, ch
	a.logger.Debug("amqp connected",
		"queue", a.opts.Queue,
		"exchange", a.opts.Exchange,
		"routing_key", a.routingKey(),
	)
	return nil
}

// setup declares the destination queue and binds it when a custom exchange is
// used. It operates on the freshly opened channel and is called from ensure.
func (a *AMQP) setup(ch *amqp091.Channel) error {
	if !a.opts.DeclareQueue {
		return nil
	}
	if _, err := ch.QueueDeclare(a.opts.Queue, a.opts.Durable, false, false, false, nil); err != nil {
		return fmt.Errorf("declare queue %q: %w", a.opts.Queue, err)
	}
	if a.opts.Exchange == "" {
		return nil
	}
	if err := ch.QueueBind(a.opts.Queue, a.routingKey(), a.opts.Exchange, false, nil); err != nil {
		return fmt.Errorf("bind queue %q to exchange %q: %w", a.opts.Queue, a.opts.Exchange, err)
	}
	return nil
}

// reset closes any live connection. Callers must hold a.mu.
func (a *AMQP) reset() {
	if a.ch != nil {
		_ = a.ch.Close()
		a.ch = nil
	}
	if a.conn != nil {
		_ = a.conn.Close()
		a.conn = nil
	}
}
