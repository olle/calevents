package emit

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"calevents/internal/calendar"
	"calevents/internal/diff"
)

// TestKafkaIntegration exercises a real broker. It is skipped unless
// KAFKA_BROKERS is set (comma-separated bootstrap servers), e.g.
// localhost:9092.
func TestKafkaIntegration(t *testing.T) {
	brokersEnv := os.Getenv("KAFKA_BROKERS")
	if brokersEnv == "" {
		t.Skip("set KAFKA_BROKERS to run against a Kafka broker")
	}
	brokers := splitBrokers(brokersEnv)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	topic := uniqueName("t")
	client := &kafka.Client{Addr: kafka.TCP(brokers...)}
	resp, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{
		Addr: kafka.TCP(brokers...),
		Topics: []kafka.TopicConfig{{
			Topic:             topic,
			NumPartitions:     1,
			ReplicationFactor: 1,
		}},
	})
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if err := resp.Errors[topic]; err != nil {
		t.Fatalf("create topic %q: %v", topic, err)
	}
	defer func() {
		_, _ = client.DeleteTopics(context.Background(), &kafka.DeleteTopicsRequest{
			Addr:   kafka.TCP(brokers...),
			Topics: []string{topic},
		})
	}()

	start := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	change := diff.Change{
		Type:       diff.Added,
		Event:      calendar.Event{ID: "evt-1", Calendar: "Work", Title: "Standup", Start: start, End: start.Add(time.Hour)},
		PollID:     "poll-1",
		DetectedAt: start,
	}

	k := NewKafka(KafkaOptions{Brokers: brokers, Topic: topic, ClientID: "calevents-test"})
	if err := k.Publish(ctx, []diff.Change{change}); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	if err := k.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     brokers,
		Topic:       topic,
		Partition:   0,
		MinBytes:    1,
		MaxBytes:    10e6,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	readCtx, readCancel := context.WithTimeout(ctx, 10*time.Second)
	defer readCancel()
	m, err := reader.ReadMessage(readCtx)
	if err != nil {
		t.Fatalf("read message: %v", err)
	}

	if got := header(m.Headers, "type"); got != string(diff.Added) {
		t.Errorf("type header = %q", got)
	}
	if got := header(m.Headers, "event_id"); got != "evt-1" {
		t.Errorf("event_id header = %q", got)
	}
	if string(m.Key) != "Work" {
		t.Errorf("key = %q, want Work", m.Key)
	}
	var decoded diff.Change
	if err := json.Unmarshal(m.Value, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Event.ID != "evt-1" || decoded.PollID != "poll-1" {
		t.Errorf("message = %+v", decoded)
	}
}

func splitBrokers(s string) []string {
	parts := strings.Split(s, ",")
	brokers := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			brokers = append(brokers, p)
		}
	}
	return brokers
}

func header(headers []kafka.Header, key string) string {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}
