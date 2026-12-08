package emit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"calendarpoll/internal/diff"
)

// Sink receives the changes detected during a poll and publishes them in the
// configured format (individual changes or aggregate statistics).
type Sink interface {
	Publish(ctx context.Context, changes []diff.Change) error
}

// Emitter delivers detected changes to an integration point.
type Emitter interface {
	Emit(ctx context.Context, changes []diff.Change) error
}

// Stdout writes one JSON object per line (NDJSON) for each change.
type Stdout struct {
	enc *json.Encoder
	mu  sync.Mutex
}

func NewStdout(w io.Writer) *Stdout {
	return &Stdout{enc: json.NewEncoder(w)}
}

func (s *Stdout) Emit(_ context.Context, changes []diff.Change) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range changes {
		if err := s.enc.Encode(c); err != nil {
			return fmt.Errorf("write change to stdout: %w", err)
		}
	}
	return nil
}

// Webhook posts a batch of changes as a single JSON request per poll.
type Webhook struct {
	URL     string
	Client  *http.Client
	Headers map[string]string
}

type webhookPayload struct {
	PollID     string        `json:"poll_id"`
	DetectedAt time.Time     `json:"detected_at"`
	Count      int           `json:"count"`
	Changes    []diff.Change `json:"changes"`
}

func NewWebhook(url string, timeout time.Duration, headers map[string]string) *Webhook {
	return &Webhook{
		URL:     url,
		Client:  &http.Client{Timeout: timeout},
		Headers: headers,
	}
}

func (w *Webhook) Emit(ctx context.Context, changes []diff.Change) error {
	if len(changes) == 0 {
		return nil
	}

	payload := webhookPayload{
		PollID:     changes[0].PollID,
		DetectedAt: changes[0].DetectedAt,
		Count:      len(changes),
		Changes:    changes,
	}
	return postJSON(ctx, w.Client, w.URL, w.Headers, payload)
}

// Multi fans out detailed changes to several emitters, collecting their errors.
type Multi struct {
	Emitters []Emitter
}

func (m Multi) Emit(ctx context.Context, changes []diff.Change) error {
	var errs []error
	for _, e := range m.Emitters {
		if e == nil {
			continue
		}
		if err := e.Emit(ctx, changes); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Publish makes Multi usable as a Sink in "changes" mode.
func (m Multi) Publish(ctx context.Context, changes []diff.Change) error {
	return m.Emit(ctx, changes)
}

func postJSON(ctx context.Context, client *http.Client, url string, headers map[string]string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("post webhook: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("webhook returned %s: %s", resp.Status, bytes.TrimSpace(snippet))
	}
	io.Copy(io.Discard, resp.Body)
	return nil
}
