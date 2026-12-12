package diff

import (
	"testing"
	"time"

	"calevents/internal/calendar"
	"calevents/internal/state"
)

func ev(id, title string) calendar.Event {
	start := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	return calendar.Event{ID: id, Title: title, Start: start, End: start.Add(time.Hour)}
}

func stored(events ...calendar.Event) *state.State {
	s := state.New()
	for _, e := range events {
		s.Events[e.ID] = state.StoredEvent{Event: e, Hash: e.Hash()}
	}
	return s
}

func TestAdded(t *testing.T) {
	prev := state.New()
	changes, next := Compute(prev, []calendar.Event{ev("1", "a")}, "p1", time.Now(), true)

	if len(changes) != 1 || changes[0].Type != Added {
		t.Fatalf("expected one added change, got %#v", changes)
	}
	if _, ok := next["1"]; !ok {
		t.Fatalf("expected next state to contain event 1")
	}
}

func TestUpdated(t *testing.T) {
	prev := stored(ev("1", "a"))
	changes, _ := Compute(prev, []calendar.Event{ev("1", "b")}, "p2", time.Now(), true)

	if len(changes) != 1 || changes[0].Type != Updated {
		t.Fatalf("expected one updated change, got %#v", changes)
	}
	if changes[0].Previous == nil || changes[0].Previous.Title != "a" {
		t.Fatalf("expected previous title to be preserved")
	}
}

func TestNoChange(t *testing.T) {
	prev := stored(ev("1", "a"))
	changes, _ := Compute(prev, []calendar.Event{ev("1", "a")}, "p3", time.Now(), true)
	if len(changes) != 0 {
		t.Fatalf("expected no changes, got %#v", changes)
	}
}

func TestComputeWindowedRetainsOutOfWindow(t *testing.T) {
	windowStart := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	inWindow := func(e calendar.Event) bool { return !e.Start.Before(windowStart) }

	old := ev("old", "old")
	old.Start = windowStart.Add(-48 * time.Hour)
	old.End = old.Start.Add(time.Hour)
	current := ev("current", "current")

	prev := stored(old, current)
	changes, next := ComputeWindowed(prev, nil, "p6", time.Now(), true, inWindow)

	if len(changes) != 1 || changes[0].Type != Removed || changes[0].Event.ID != "current" {
		t.Fatalf("expected only the in-window event removed, got %#v", changes)
	}
	if _, ok := next["old"]; !ok {
		t.Fatalf("out-of-window event should be retained in next state")
	}
	if _, ok := next["current"]; ok {
		t.Fatalf("removed in-window event should be dropped from next state")
	}
}

func TestComputeWindowedUpdatesOutOfWindow(t *testing.T) {
	windowStart := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	inWindow := func(e calendar.Event) bool { return !e.Start.Before(windowStart) }

	old := ev("old", "before")
	old.Start = windowStart.Add(-48 * time.Hour)
	old.End = old.Start.Add(time.Hour)
	updated := old
	updated.Title = "after"

	changes, next := ComputeWindowed(stored(old), []calendar.Event{updated}, "p7", time.Now(), true, inWindow)
	if len(changes) != 1 || changes[0].Type != Updated {
		t.Fatalf("expected one updated change, got %#v", changes)
	}
	if next["old"].Event.Title != "after" {
		t.Fatalf("next state was not updated")
	}
}

func TestRemoved(t *testing.T) {
	prev := stored(ev("1", "a"), ev("2", "b"))

	changes, next := Compute(prev, []calendar.Event{ev("1", "a")}, "p4", time.Now(), true)
	if len(changes) != 1 || changes[0].Type != Removed || changes[0].Event.ID != "2" {
		t.Fatalf("expected event 2 removed, got %#v", changes)
	}
	if _, ok := next["2"]; ok {
		t.Fatalf("removed event should be dropped from next state")
	}

	changes, _ = Compute(prev, []calendar.Event{ev("1", "a")}, "p5", time.Now(), false)
	if len(changes) != 0 {
		t.Fatalf("expected removals suppressed, got %#v", changes)
	}
}
