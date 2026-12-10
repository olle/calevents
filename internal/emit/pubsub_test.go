package emit

import (
	"context"
	"testing"
)

var (
	_ Emitter      = (*PubSub)(nil)
	_ StatsEmitter = (*PubSub)(nil)
)

func TestPubSubSkipsEmpty(t *testing.T) {
	p := NewPubSub(PubSubOptions{Project: "demo", Topic: "calevents"})
	defer p.Close()

	if err := p.Emit(context.Background(), nil); err != nil {
		t.Fatalf("Emit with no changes should not connect or fail: %v", err)
	}
	if err := p.EmitSummary(context.Background(), Summary{}); err != nil {
		t.Fatalf("EmitSummary with no changes should not connect or fail: %v", err)
	}
}

func TestPubSubCloseWithoutClient(t *testing.T) {
	p := NewPubSub(PubSubOptions{Project: "demo", Topic: "calevents"})
	if err := p.Close(); err != nil {
		t.Fatalf("Close without client: %v", err)
	}
}

func TestPubSubOrderingKey(t *testing.T) {
	withKey := NewPubSub(PubSubOptions{OrderingKey: "calendar"})
	if msg := withKey.message([]byte("x"), nil); msg.OrderingKey != "calendar" {
		t.Errorf("OrderingKey = %q, want calendar", msg.OrderingKey)
	}
	withoutKey := NewPubSub(PubSubOptions{})
	if msg := withoutKey.message([]byte("x"), nil); msg.OrderingKey != "" {
		t.Errorf("OrderingKey = %q, want empty", msg.OrderingKey)
	}
}
