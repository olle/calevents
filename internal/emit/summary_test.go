package emit

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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

func TestStatsStdout(t *testing.T) {
	var buf bytes.Buffer
	s := NewStatsStdout(&buf)
	if err := s.PublishSummary(context.Background(), Summarize([]diff.Change{change("Work", diff.Added)})); err != nil {
		t.Fatalf("PublishSummary: %v", err)
	}

	lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
	if len(lines) != 1 {
		t.Fatalf("expected 1 line, got %d", len(lines))
	}
	var got Summary
	if err := json.Unmarshal(lines[0], &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Total != 1 || len(got.Calendars) != 1 || got.Calendars[0].Calendar != "Work" {
		t.Errorf("summary = %+v", got)
	}
}

func TestStatsWebhook(t *testing.T) {
	var got Summary
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	wh := NewStatsWebhook(srv.URL, 2*time.Second, nil)
	if err := wh.PublishSummary(context.Background(), Summarize([]diff.Change{change("Home", diff.Removed)})); err != nil {
		t.Fatalf("PublishSummary: %v", err)
	}
	if got.Mode != ModeStats || got.Total != 1 || got.Calendars[0].Calendar != "Home" {
		t.Errorf("payload = %+v", got)
	}
}

func TestStatsSinkEmpty(t *testing.T) {
	s := StatsSink{}
	if err := s.Publish(context.Background(), nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}
