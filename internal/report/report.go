// Package report aggregates detected changes into per-calendar statistics.
package report

import (
	"sort"
	"time"

	"calevents/internal/diff"
)

const (
	// ModeChanges publishes each detected change individually.
	ModeChanges = "changes"
	// ModeStats publishes only aggregate change counts.
	ModeStats = "stats"
)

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
