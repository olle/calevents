package emit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"calevents/internal/diff"
	"calevents/internal/report"
)

// SummaryPublisher delivers an aggregate summary to an integration point. It is
// the element contract for StatsSink.
type SummaryPublisher interface {
	PublishSummary(ctx context.Context, summary report.Summary) error
}

// StatsStdout writes the summary as a single JSON line.
type StatsStdout struct {
	enc *json.Encoder
	mu  sync.Mutex
}

func NewStatsStdout(w io.Writer) *StatsStdout {
	return &StatsStdout{enc: json.NewEncoder(w)}
}

func (s *StatsStdout) PublishSummary(_ context.Context, summary report.Summary) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.enc.Encode(summary); err != nil {
		return fmt.Errorf("write summary to stdout: %w", err)
	}
	return nil
}

// StatsWebhook posts the summary as a single JSON request per poll.
type StatsWebhook struct {
	URL     string
	Client  *http.Client
	Headers map[string]string
}

func NewStatsWebhook(url string, timeout time.Duration, headers map[string]string) *StatsWebhook {
	return &StatsWebhook{
		URL:     url,
		Client:  &http.Client{Timeout: timeout},
		Headers: headers,
	}
}

func (w *StatsWebhook) PublishSummary(ctx context.Context, summary report.Summary) error {
	if summary.Total == 0 {
		return nil
	}
	return postJSON(ctx, w.Client, w.URL, w.Headers, summary)
}

// StatsSink aggregates changes into a Summary and publishes it to several
// summary publishers in "stats" mode. It satisfies the poller's Sink port.
type StatsSink struct {
	Sinks []SummaryPublisher
}

func (s StatsSink) Publish(ctx context.Context, changes []diff.Change) error {
	if len(changes) == 0 {
		return nil
	}
	summary := report.Summarize(changes)

	var errs []error
	for _, e := range s.Sinks {
		if e == nil {
			continue
		}
		if err := e.PublishSummary(ctx, summary); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
