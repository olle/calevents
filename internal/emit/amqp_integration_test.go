package emit

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	amqp091 "github.com/rabbitmq/amqp091-go"

	"calevents/internal/calendar"
	"calevents/internal/diff"
)

// TestAMQPIntegration exercises a real broker. It is skipped unless
// CALEVENTS_AMQP_URL is set, e.g. amqp://guest:guest@localhost:5672/.
func TestAMQPIntegration(t *testing.T) {
	url := os.Getenv("CALEVENTS_AMQP_URL")
	if url == "" {
		t.Skip("set CALEVENTS_AMQP_URL to run against a RabbitMQ broker")
	}

	start := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	change := diff.Change{
		Type:       diff.Added,
		Event:      calendar.Event{ID: "evt-1", Calendar: "Work", Title: "Standup", Start: start, End: start.Add(time.Hour)},
		PollID:     "poll-1",
		DetectedAt: start,
	}

	t.Run("default exchange", func(t *testing.T) {
		queue := uniqueName("q")
		conn, ch := dial(t, url)
		defer conn.Close()
		defer func() { _, _ = ch.QueueDelete(queue, false, false, false) }()

		a := NewAMQP(AMQPOptions{URL: url, Queue: queue, DeclareQueue: true, Durable: true, Persistent: true})
		defer a.Close()

		if err := a.Publish(context.Background(), []diff.Change{change}); err != nil {
			t.Fatalf("Emit: %v", err)
		}
		expectMessage(t, ch, queue)
	})

	t.Run("custom exchange with binding", func(t *testing.T) {
		queue := uniqueName("q")
		exchange := uniqueName("ex")
		conn, ch := dial(t, url)
		defer conn.Close()
		defer func() { _, _ = ch.QueueDelete(queue, false, false, false) }()

		if err := ch.ExchangeDeclare(exchange, "direct", false, true, false, false, nil); err != nil {
			t.Fatalf("declare exchange: %v", err)
		}
		defer func() { _ = ch.ExchangeDelete(exchange, false, false) }()

		a := NewAMQP(AMQPOptions{
			URL: url, Exchange: exchange, RoutingKey: "calendar.events", Queue: queue,
			DeclareQueue: true, Durable: true, Persistent: true,
		})
		defer a.Close()

		if err := a.Publish(context.Background(), []diff.Change{change}); err != nil {
			t.Fatalf("Emit: %v", err)
		}
		expectMessage(t, ch, queue)
	})
}

func dial(t *testing.T, url string) (*amqp091.Connection, *amqp091.Channel) {
	t.Helper()
	conn, err := amqp091.Dial(url)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		t.Fatalf("channel: %v", err)
	}
	return conn, ch
}

func expectMessage(t *testing.T, ch *amqp091.Channel, queue string) {
	t.Helper()
	msgs, err := ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	select {
	case d, ok := <-msgs:
		if !ok {
			t.Fatal("delivery channel closed")
		}
		if d.ContentType != "application/json" {
			t.Errorf("ContentType = %q", d.ContentType)
		}
		if d.Type != string(diff.Added) {
			t.Errorf("Type = %q", d.Type)
		}
		var got diff.Change
		if err := json.Unmarshal(d.Body, &got); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if got.Event.ID != "evt-1" || got.PollID != "poll-1" {
			t.Errorf("message = %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for message")
	}
}

func uniqueName(prefix string) string {
	return "calevents-test-" + prefix + "-" + time.Now().Format("150405.000000000")
}
