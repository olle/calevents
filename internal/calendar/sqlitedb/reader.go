package sqlitedb

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"strconv"
	"sync"
	"time"

	// Pure-Go SQLite driver; avoids cgo for the initial implementation.
	_ "modernc.org/sqlite"

	"calevents/internal/calendar"
)

// appleEpoch is the number of seconds between the Unix epoch (1970-01-01) and
// the Apple/Core Data reference date (2001-01-01).
const appleEpoch = 978307200

// entityEvent is the CalendarItem.entity_type value for regular events.
const entityEvent = 2

// Options configures the SQLite reader.
type Options struct {
	Path             string
	BusyTimeout      time.Duration
	IncludeCalendars []string
	ExcludeCalendars []string
	Lookback         time.Duration
	Lookahead        time.Duration
}

// Reader reads events from the macOS Calendar SQLite database.
type Reader struct {
	db        *sql.DB
	include   map[string]bool
	exclude   map[string]bool
	lookback  time.Duration
	lookahead time.Duration

	// locCache memoizes time.LoadLocation results; loading a zoneinfo file per
	// row was the dominant cost when reading large calendars.
	locCache sync.Map
}

// New opens the Calendar database read-only.
func New(opts Options) (*Reader, error) {
	if opts.Path == "" {
		return nil, fmt.Errorf("database path is empty")
	}
	if opts.BusyTimeout <= 0 {
		opts.BusyTimeout = 5 * time.Second
	}

	db, err := sql.Open("sqlite", dataSourceName(opts.Path, opts.BusyTimeout))
	if err != nil {
		return nil, fmt.Errorf("open calendar database: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("open calendar database %q: %w", opts.Path, err)
	}

	return &Reader{
		db:        db,
		include:   toSet(opts.IncludeCalendars),
		exclude:   toSet(opts.ExcludeCalendars),
		lookback:  opts.Lookback,
		lookahead: opts.Lookahead,
	}, nil
}

func dataSourceName(path string, busy time.Duration) string {
	u := url.URL{Scheme: "file", Path: path}
	q := u.Query()
	q.Set("mode", "ro")
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", busy.Milliseconds()))
	q.Add("_pragma", "query_only(1)")
	u.RawQuery = q.Encode()
	return u.String()
}

func toSet(values []string) map[string]bool {
	if len(values) == 0 {
		return nil
	}
	set := make(map[string]bool, len(values))
	for _, v := range values {
		set[v] = true
	}
	return set
}

// Close releases the database handle.
func (r *Reader) Close() error {
	return r.db.Close()
}

var baseQuery = `
SELECT
	ci.ROWID,
	COALESCE(ci.UUID, ''),
	COALESCE(ci.summary, ''),
	COALESCE(ci.start_date, 0),
	COALESCE(ci.start_tz, ''),
	COALESCE(ci.end_date, 0),
	COALESCE(ci.end_tz, ''),
	COALESCE(ci.all_day, 0),
	COALESCE(c.title, ''),
	COALESCE((SELECT l.title FROM Location l WHERE l.item_owner_id = ci.ROWID LIMIT 1), ''),
	COALESCE(ci.url, ''),
	COALESCE(ci.description, ''),
	COALESCE(ci.has_recurrences, 0),
	COALESCE(ci.last_modified, 0)
FROM CalendarItem ci
JOIN Calendar c ON c.ROWID = ci.calendar_id
WHERE ci.entity_type = ` + strconv.Itoa(entityEvent)

func (r *Reader) Read(ctx context.Context) (calendar.Snapshot, error) {
	return r.read(ctx, false)
}

// ReadAll reads every event, ignoring the configured lookback/lookahead
// window. Calendar include/exclude filters still apply. The poller uses it for
// periodic sweeps so changes to older events are not missed.
func (r *Reader) ReadAll(ctx context.Context) (calendar.Snapshot, error) {
	return r.read(ctx, true)
}

func (r *Reader) read(ctx context.Context, all bool) (calendar.Snapshot, error) {
	now := time.Now().UTC()
	query := baseQuery
	var args []any

	if !all {
		if r.lookback > 0 {
			query += " AND ci.start_date >= ?"
			args = append(args, goToApple(now.Add(-r.lookback)))
		}
		if r.lookahead > 0 {
			query += " AND ci.start_date <= ?"
			args = append(args, goToApple(now.Add(r.lookahead)))
		}
	}
	query += " ORDER BY ci.start_date, ci.ROWID"

	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return calendar.Snapshot{}, fmt.Errorf("query calendar items: %w", err)
	}
	defer rows.Close()

	snapshot := calendar.Snapshot{TakenAt: now}
	for rows.Next() {
		var (
			rowID                               int64
			uuid, summary, startTZ, endTZ       string
			calendarTitle, location, url, notes string
			startDate, endDate, lastModified    float64
			allDay, hasRecurrences              int
		)
		if err := rows.Scan(
			&rowID, &uuid, &summary,
			&startDate, &startTZ,
			&endDate, &endTZ,
			&allDay, &calendarTitle, &location,
			&url, &notes, &hasRecurrences, &lastModified,
		); err != nil {
			return calendar.Snapshot{}, fmt.Errorf("scan calendar item: %w", err)
		}

		if !r.keep(calendarTitle) {
			continue
		}

		id := uuid
		if id == "" {
			id = "rowid:" + strconv.FormatInt(rowID, 10)
		}

		snapshot.Events = append(snapshot.Events, calendar.Event{
			ID:           id,
			Calendar:     calendarTitle,
			Title:        summary,
			Location:     location,
			Start:        r.appleToTime(startDate, startTZ, allDay != 0),
			End:          r.appleToTime(endDate, endTZ, allDay != 0),
			AllDay:       allDay != 0,
			URL:          url,
			Notes:        notes,
			Recurring:    hasRecurrences != 0,
			LastModified: r.appleToTime(lastModified, "", false),
		})
	}
	if err := rows.Err(); err != nil {
		return calendar.Snapshot{}, fmt.Errorf("iterate calendar items: %w", err)
	}

	return snapshot, nil
}

func (r *Reader) keep(calendarTitle string) bool {
	if len(r.include) > 0 && !r.include[calendarTitle] {
		return false
	}
	if r.exclude[calendarTitle] {
		return false
	}
	return true
}

// goToApple converts a time.Time to Apple's reference-date seconds.
func goToApple(t time.Time) float64 {
	return float64(t.Unix() - appleEpoch)
}

// appleToTime converts Apple reference-date seconds to a time.Time. All-day
// events are anchored in UTC; timed events use their stored timezone.
func (r *Reader) appleToTime(seconds float64, tz string, allDay bool) time.Time {
	if seconds == 0 {
		return time.Time{}
	}
	sec := int64(seconds)
	nsec := int64((seconds - float64(sec)) * float64(time.Second))
	t := time.Unix(appleEpoch+sec, nsec)
	if allDay || tz == "" {
		return t.UTC()
	}
	return t.In(r.location(tz))
}

// location returns a cached *time.Location for the given IANA zone name.
func (r *Reader) location(tz string) *time.Location {
	if cached, ok := r.locCache.Load(tz); ok {
		return cached.(*time.Location)
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		loc = time.UTC
	}
	r.locCache.Store(tz, loc)
	return loc
}
