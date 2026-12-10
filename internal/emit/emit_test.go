package emit

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"calevents/internal/calendar"
	"calevents/internal/diff"
)

func sampleChanges() []diff.Change {
	start := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	return []diff.Change{{
		Type:       diff.Added,
		Event:      calendar.Event{ID: "1", Title: "x", Start: start, End: start.Add(time.Hour)},
		DetectedAt: start,
		PollID:     "p1",
	}}
}

func TestWebhookPostsPayload(t *testing.T) {
	var got webhookPayload
	var contentType string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contentType = r.Header.Get("Content-Type")
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	wh := NewWebhook(srv.URL, 2*time.Second, map[string]string{"X-Test": "1"})
	if err := wh.Publish(context.Background(), sampleChanges()); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if contentType != "application/json" {
		t.Errorf("Content-Type = %q", contentType)
	}
	if got.PollID != "p1" || got.Count != 1 || len(got.Changes) != 1 {
		t.Errorf("payload = %+v", got)
	}
}

func TestWebhookNon2xx(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusInternalServerError)
	}))
	defer srv.Close()

	wh := NewWebhook(srv.URL, 2*time.Second, nil)
	if err := wh.Publish(context.Background(), sampleChanges()); err == nil {
		t.Fatalf("expected error for non-2xx response")
	}
}
