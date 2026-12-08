package calendar

import (
	"testing"
	"time"
)

func baseEvent() Event {
	start := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	return Event{
		ID:           "abc",
		Calendar:     "Home",
		Title:        "Dentist",
		Location:     "Clinic",
		Start:        start,
		End:          start.Add(time.Hour),
		AllDay:       false,
		URL:          "https://example.com",
		Notes:        "bring card",
		Recurring:    false,
		LastModified: start.Add(-time.Hour),
	}
}

func TestHashStable(t *testing.T) {
	a := baseEvent()
	b := baseEvent()
	if a.Hash() != b.Hash() {
		t.Fatalf("expected identical events to hash equally")
	}
}

func TestHashChangesWithField(t *testing.T) {
	a := baseEvent()
	b := baseEvent()
	b.Title = "Dentist (moved)"
	if a.Hash() == b.Hash() {
		t.Fatalf("expected hash to change when title changes")
	}
}

func TestHashIncludesLastModified(t *testing.T) {
	a := baseEvent()
	b := baseEvent()
	b.LastModified = b.LastModified.Add(time.Minute)
	if a.Hash() == b.Hash() {
		t.Fatalf("expected hash to change when last_modified changes")
	}
}
