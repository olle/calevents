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
	"calevents/internal/report"
)

func change(calendarName string, t diff.Type) diff.Change {
	return diff.Change{
		Type:       t,
		Event:      calendar.Event{Calendar: calendarName, ID: calendarName + string(t)},
		DetectedAt: time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC),
		PollID:     "poll-1",
	}
}

func TestStatsStdout(t *testing.T) {
	var buf bytes.Buffer
	s := NewStatsStdout(&buf)
	if err := s.PublishSummary(context.Background(), report.Summarize([]diff.Change{change("Work", diff.Added)})); err != nil {
		t.Fatalf("PublishSummary: %v", err)
	}

	lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
	if len(lines) != 1 {
		t.Fatalf("expected 1 line, got %d", len(lines))
	}
	var got report.Summary
	if err := json.Unmarshal(lines[0], &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Total != 1 || len(got.Calendars) != 1 || got.Calendars[0].Calendar != "Work" {
		t.Errorf("summary = %+v", got)
	}
}

func TestStatsWebhook(t *testing.T) {
	var got report.Summary
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	wh := NewStatsWebhook(srv.URL, 2*time.Second, nil)
	if err := wh.PublishSummary(context.Background(), report.Summarize([]diff.Change{change("Home", diff.Removed)})); err != nil {
		t.Fatalf("PublishSummary: %v", err)
	}
	if got.Mode != report.ModeStats || got.Total != 1 || got.Calendars[0].Calendar != "Home" {
		t.Errorf("payload = %+v", got)
	}
}

func TestStatsSinkEmpty(t *testing.T) {
	s := StatsSink{}
	if err := s.Publish(context.Background(), nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func TestMultiWithStatsSink(t *testing.T) {
	var changesBuf, statsBuf bytes.Buffer
	sink := Multi{Sinks: []Publisher{
		NewStdout(&changesBuf),
		StatsSink{Sinks: []SummaryPublisher{NewStatsStdout(&statsBuf)}},
	}}

	if err := sink.Publish(context.Background(), sampleChanges()); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if !bytes.Contains(changesBuf.Bytes(), []byte(`"type":"added"`)) {
		t.Errorf("changes output = %q", changesBuf.String())
	}
	if !bytes.Contains(statsBuf.Bytes(), []byte(`"mode":"stats"`)) {
		t.Errorf("stats output = %q", statsBuf.String())
	}
}
