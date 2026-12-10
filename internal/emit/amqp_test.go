package emit

import (
	"context"
	"testing"

	"calevents/internal/report"
)

var (
	_ Publisher        = (*AMQP)(nil)
	_ SummaryPublisher = (*AMQP)(nil)
)

func testAMQPOptions() AMQPOptions {
	return AMQPOptions{
		URL:          "amqp://guest:guest@localhost:5672/",
		Queue:        "calevents",
		DeclareQueue: true,
		Durable:      true,
		Persistent:   true,
	}
}

func TestAMQPSkipsEmpty(t *testing.T) {
	a := NewAMQP(testAMQPOptions())
	defer a.Close()

	if err := a.Publish(context.Background(), nil); err != nil {
		t.Fatalf("Publish with no changes should not connect or fail: %v", err)
	}
	if err := a.PublishSummary(context.Background(), report.Summary{}); err != nil {
		t.Fatalf("PublishSummary with no changes should not connect or fail: %v", err)
	}
}

func TestAMQPCloseWithoutConnection(t *testing.T) {
	a := NewAMQP(testAMQPOptions())
	if err := a.Close(); err != nil {
		t.Fatalf("Close without connection: %v", err)
	}
}

func TestAMQPRoutingKey(t *testing.T) {
	tests := []struct {
		name string
		opts AMQPOptions
		want string
	}{
		{"default exchange uses queue", AMQPOptions{Queue: "q", RoutingKey: "ignored"}, "q"},
		{"custom exchange no key falls back to queue", AMQPOptions{Queue: "q", Exchange: "ex"}, "q"},
		{"custom exchange uses routing key", AMQPOptions{Queue: "q", Exchange: "ex", RoutingKey: "rk"}, "rk"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := NewAMQP(tt.opts).routingKey(); got != tt.want {
				t.Errorf("routingKey() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestAMQPDeliveryMode(t *testing.T) {
	if got := NewAMQP(AMQPOptions{Persistent: true}).deliveryMode(); got != 2 {
		t.Errorf("persistent delivery mode = %d, want 2", got)
	}
	if got := NewAMQP(AMQPOptions{Persistent: false}).deliveryMode(); got != 1 {
		t.Errorf("transient delivery mode = %d, want 1", got)
	}
}
