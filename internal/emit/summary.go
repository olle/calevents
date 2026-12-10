package emit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"

	"calevents/internal/diff"
)

// ModeStats is the emit mode that publishes only aggregate change counts.
const ModeStats = "stats"

// CalendarStats holds the change counts for a single calendar.
type CalendarStats struct {
	Calendar string `json:"calendar"`
	Added    int    `json:"added"`
	Updated  int    `json:"updated"`
	Removed  int    `json:"removed"`
	Total    int    `json:"total"`
}

// Summary is the aggregate of all changes in a poll, grouped by calendar.
type Summary struct {
	Mode       string          `json:"mode"`
	PollID     string          `json:"poll_id"`
	DetectedAt time.Time       `json:"detected_at"`
	Total      int             `json:"total"`
	Calendars  []CalendarStats `json:"calendars"`
}

// Summarize groups changes by calendar and counts them by change type.
func Summarize(changes []diff.Change) Summary {
	summary := Summary{Mode: ModeStats, Total: len(changes)}
	if len(changes) > 0 {
		summary.PollID = changes[0].PollID
		summary.DetectedAt = changes[0].DetectedAt
	}

	byCalendar := make(map[string]*CalendarStats)
	for _, c := range changes {
		key := c.Event.Calendar
		stats, ok := byCalendar[key]
		if !ok {
			stats = &CalendarStats{Calendar: key}
			byCalendar[key] = stats
		}
		switch c.Type {
		case diff.Added:
			stats.Added++
		case diff.Updated:
			stats.Updated++
		case diff.Removed:
			stats.Removed++
		}
		stats.Total++
	}

	summary.Calendars = make([]CalendarStats, 0, len(byCalendar))
	for _, stats := range byCalendar {
		summary.Calendars = append(summary.Calendars, *stats)
	}
	sort.Slice(summary.Calendars, func(i, j int) bool {
		return summary.Calendars[i].Calendar < summary.Calendars[j].Calendar
	})
	return summary
}

// SummaryPublisher delivers an aggregate summary to an integration point. It is
// the element contract for StatsSink.
type SummaryPublisher interface {
	PublishSummary(ctx context.Context, summary Summary) error
}

// StatsStdout writes the summary as a single JSON line.
type StatsStdout struct {
	enc *json.Encoder
	mu  sync.Mutex
}

func NewStatsStdout(w io.Writer) *StatsStdout {
	return &StatsStdout{enc: json.NewEncoder(w)}
}

func (s *StatsStdout) PublishSummary(_ context.Context, summary Summary) error {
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

func (w *StatsWebhook) PublishSummary(ctx context.Context, summary Summary) error {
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
	summary := Summarize(changes)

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
