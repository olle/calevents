package emit

import (
	"context"
	"testing"
)

var (
	_ Emitter      = (*Kafka)(nil)
	_ StatsEmitter = (*Kafka)(nil)
)

func TestKafkaSkipsEmpty(t *testing.T) {
	k := NewKafka(KafkaOptions{Brokers: []string{"localhost:9092"}, Topic: "calevents"})
	defer k.Close()

	if err := k.Emit(context.Background(), nil); err != nil {
		t.Fatalf("Emit with no changes should not connect or fail: %v", err)
	}
	if err := k.EmitSummary(context.Background(), Summary{}); err != nil {
		t.Fatalf("EmitSummary with no changes should not connect or fail: %v", err)
	}
}

func TestKafkaCloseWithoutWriter(t *testing.T) {
	k := NewKafka(KafkaOptions{Brokers: []string{"localhost:9092"}, Topic: "calevents"})
	if err := k.Close(); err != nil {
		t.Fatalf("Close without writer: %v", err)
	}
}

func TestKafkaLazyWriter(t *testing.T) {
	k := NewKafka(KafkaOptions{Brokers: []string{"localhost:9092"}, Topic: "calevents"})

	if k.writer != nil {
		t.Fatal("writer should not exist before the first publish")
	}
	if err := k.ensure(); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if k.writer == nil {
		t.Fatal("ensure should create the writer")
	}
	if err := k.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if k.writer != nil {
		t.Fatal("Close should release the writer")
	}
}
