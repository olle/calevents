package diff

import (
	"sort"
	"time"

	"calevents/internal/calendar"
	"calevents/internal/state"
)

// Type describes how an event changed between two polls.
type Type string

const (
	Added   Type = "added"
	Updated Type = "updated"
	Removed Type = "removed"
)

// Change is a single detected change, suitable for JSON emission.
type Change struct {
	Type       Type            `json:"type"`
	Event      calendar.Event  `json:"event"`
	Previous   *calendar.Event `json:"previous,omitempty"`
	DetectedAt time.Time       `json:"detected_at"`
	PollID     string          `json:"poll_id"`
}

// Compute diffs the current snapshot against the previous state and returns
// the changes plus the next state's event map. Removed events are only
// reported when includeRemoved is true, but they are always dropped from the
// next map.
func Compute(prev *state.State, current []calendar.Event, pollID string, now time.Time, includeRemoved bool) ([]Change, map[string]state.StoredEvent) {
	return compute(prev, current, pollID, now, includeRemoved, nil)
}

// ComputeWindowed diffs a snapshot that only covers the events inside the
// reader's normal time window. Events outside that window are retained from
// the previous state instead of being reported as removed, so a later full
// sweep can reconcile them. A nil inWindow predicate behaves like Compute.
func ComputeWindowed(prev *state.State, current []calendar.Event, pollID string, now time.Time, includeRemoved bool, inWindow func(calendar.Event) bool) ([]Change, map[string]state.StoredEvent) {
	return compute(prev, current, pollID, now, includeRemoved, inWindow)
}

func compute(prev *state.State, current []calendar.Event, pollID string, now time.Time, includeRemoved bool, inWindow func(calendar.Event) bool) ([]Change, map[string]state.StoredEvent) {
	if prev == nil {
		prev = state.New()
	}

	next := make(map[string]state.StoredEvent, len(current))
	changes := make([]Change, 0)

	// A windowed read is not authoritative for events outside its window, so
	// carry them over. The full read of a sweep replaces the map instead.
	if inWindow != nil {
		for id, previous := range prev.Events {
			if !inWindow(previous.Event) {
				next[id] = previous
			}
		}
	}

	for _, ev := range current {
		h := ev.Hash()
		next[ev.ID] = state.StoredEvent{Event: ev, Hash: h}

		previous, ok := prev.Events[ev.ID]
		switch {
		case !ok:
			changes = append(changes, Change{
				Type:       Added,
				Event:      ev,
				DetectedAt: now,
				PollID:     pollID,
			})
		case previous.Hash != h:
			prevEvent := previous.Event
			changes = append(changes, Change{
				Type:       Updated,
				Event:      ev,
				Previous:   &prevEvent,
				DetectedAt: now,
				PollID:     pollID,
			})
		}
	}

	if includeRemoved {
		for id, previous := range prev.Events {
			if _, ok := next[id]; ok {
				continue
			}
			removed := previous.Event
			changes = append(changes, Change{
				Type:       Removed,
				Event:      removed,
				DetectedAt: now,
				PollID:     pollID,
			})
		}
	}

	sort.SliceStable(changes, func(i, j int) bool {
		a, b := changes[i].Event, changes[j].Event
		if a.Start.Equal(b.Start) {
			if a.ID == b.ID {
				return changes[i].Type < changes[j].Type
			}
			return a.ID < b.ID
		}
		return a.Start.Before(b.Start)
	})

	return changes, next
}
