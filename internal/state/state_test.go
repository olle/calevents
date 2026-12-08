package state

import (
	"path/filepath"
	"testing"
	"time"

	"calendarpoll/internal/calendar"
)

func TestLoadMissing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "state.json")
	s, exists, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if exists {
		t.Fatalf("expected exists=false for missing file")
	}
	if s.Events == nil {
		t.Fatalf("expected initialized events map")
	}
}

func TestSaveLoadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	start := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	event := calendar.Event{ID: "1", Title: "x", Start: start, End: start.Add(time.Hour)}

	s := New()
	s.UpdatedAt = start
	s.LastPollID = "poll-1"
	s.Events["1"] = StoredEvent{Event: event, Hash: event.Hash()}

	if err := Save(path, s); err != nil {
		t.Fatalf("Save: %v", err)
	}

	got, exists, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !exists {
		t.Fatalf("expected exists=true")
	}
	if got.LastPollID != "poll-1" {
		t.Fatalf("LastPollID = %q, want poll-1", got.LastPollID)
	}
	if got.Events["1"].Hash != event.Hash() {
		t.Fatalf("hash mismatch after round trip")
	}
	if !got.Events["1"].Event.Start.Equal(start) {
		t.Fatalf("start mismatch after round trip")
	}
}
