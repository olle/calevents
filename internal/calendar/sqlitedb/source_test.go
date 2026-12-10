package sqlitedb

import (
	"context"
	"testing"
	"time"
)

func TestNewSourceWithoutWatch(t *testing.T) {
	src, err := NewSource(SourceOptions{Reader: Options{Path: newTestDB(t)}})
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	defer src.Close()

	if src.Changes() != nil {
		t.Fatal("expected a nil changes channel when watching is disabled")
	}
	snap, err := src.Read(context.Background())
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(snap.Events) != 2 {
		t.Fatalf("got %d events, want 2", len(snap.Events))
	}
}

func TestNewSourceWithWatch(t *testing.T) {
	src, err := NewSource(SourceOptions{
		Reader:        Options{Path: newTestDB(t)},
		Watch:         true,
		WatchDebounce: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	defer src.Close()

	if src.Changes() == nil {
		t.Fatal("expected a changes channel when watching is enabled")
	}
}
