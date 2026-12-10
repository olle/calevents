package emit

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"cloud.google.com/go/pubsub"

	"calevents/internal/calendar"
	"calevents/internal/diff"
)

// TestPubSubIntegration exercises the emulator or a real project. It is skipped
// unless PUBSUB_EMULATOR_HOST is set (e.g. localhost:8085).
func TestPubSubIntegration(t *testing.T) {
	if os.Getenv("PUBSUB_EMULATOR_HOST") == "" {
		t.Skip("set PUBSUB_EMULATOR_HOST to run against the Pub/Sub emulator")
	}
	project := os.Getenv("CALEVENTS_PUBSUB_PROJECT")
	if project == "" {
		project = "calevents-demo"
	}

	ctx := context.Background()
	client, err := pubsub.NewClient(ctx, project)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	defer client.Close()

	topicID := uniqueName("topic")
	topic, err := client.CreateTopic(ctx, topicID)
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}
	defer func() { _ = topic.Delete(context.Background()) }()

	subID := uniqueName("sub")
	sub, err := client.CreateSubscription(ctx, subID, pubsub.SubscriptionConfig{Topic: topic})
	if err != nil {
		t.Fatalf("create subscription: %v", err)
	}
	defer func() { _ = sub.Delete(context.Background()) }()

	start := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	change := diff.Change{
		Type:       diff.Added,
		Event:      calendar.Event{ID: "evt-1", Calendar: "Work", Title: "Standup", Start: start, End: start.Add(time.Hour)},
		PollID:     "poll-1",
		DetectedAt: start,
	}

	p := NewPubSub(PubSubOptions{Project: project, Topic: topicID})
	defer p.Close()
	if err := p.Publish(ctx, []diff.Change{change}); err != nil {
		t.Fatalf("Emit: %v", err)
	}

	recvCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	got := make(chan *pubsub.Message, 1)
	go func() {
		_ = sub.Receive(recvCtx, func(_ context.Context, m *pubsub.Message) {
			select {
			case got <- m:
			default:
			}
			m.Ack()
			cancel()
		})
	}()

	select {
	case m := <-got:
		if m.Attributes["type"] != string(diff.Added) {
			t.Errorf("type attribute = %q", m.Attributes["type"])
		}
		if m.Attributes["event_id"] != "evt-1" {
			t.Errorf("event_id attribute = %q", m.Attributes["event_id"])
		}
		var decoded diff.Change
		if err := json.Unmarshal(m.Data, &decoded); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if decoded.Event.ID != "evt-1" || decoded.PollID != "poll-1" {
			t.Errorf("message = %+v", decoded)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for message")
	}
}
