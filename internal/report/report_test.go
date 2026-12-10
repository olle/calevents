package report

import (
	"testing"
	"time"

	"calevents/internal/calendar"
	"calevents/internal/diff"
)

func change(calendarName string, t diff.Type) diff.Change {
	return diff.Change{
		Type:       t,
		Event:      calendar.Event{Calendar: calendarName, ID: calendarName + string(t)},
		DetectedAt: time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC),
		PollID:     "poll-1",
	}
}

func TestSummarize(t *testing.T) {
	changes := []diff.Change{
		change("Work", diff.Added),
		change("Work", diff.Added),
		change("Work", diff.Updated),
		change("Home", diff.Removed),
	}

	summary := Summarize(changes)
	if summary.Mode != ModeStats {
		t.Errorf("Mode = %q", summary.Mode)
	}
	if summary.PollID != "poll-1" {
		t.Errorf("PollID = %q", summary.PollID)
	}
	if summary.Total != 4 {
		t.Errorf("Total = %d, want 4", summary.Total)
	}
	if len(summary.Calendars) != 2 {
		t.Fatalf("got %d calendar groups, want 2", len(summary.Calendars))
	}

	// Sorted by name: Home, then Work.
	home, work := summary.Calendars[0], summary.Calendars[1]
	if home.Calendar != "Home" || home.Removed != 1 || home.Total != 1 {
		t.Errorf("Home stats = %+v", home)
	}
	if work.Calendar != "Work" || work.Added != 2 || work.Updated != 1 || work.Total != 3 {
		t.Errorf("Work stats = %+v", work)
	}
}
