package sqlitedb

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

const testSchema = `
CREATE TABLE Calendar (ROWID INTEGER PRIMARY KEY, title TEXT);
CREATE TABLE CalendarItem (
	ROWID INTEGER PRIMARY KEY,
	UUID TEXT,
	summary TEXT,
	start_date REAL,
	start_tz TEXT,
	end_date REAL,
	end_tz TEXT,
	all_day INTEGER,
	calendar_id INTEGER,
	entity_type INTEGER,
	has_recurrences INTEGER,
	last_modified REAL,
	url TEXT,
	description TEXT
);
CREATE TABLE Location (ROWID INTEGER PRIMARY KEY, title TEXT, item_owner_id INTEGER);
`

func newTestDB(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "Calendar.sqlitedb")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec(testSchema); err != nil {
		t.Fatalf("schema: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO Calendar (ROWID, title) VALUES (1, 'Home'), (2, 'Work')`); err != nil {
		t.Fatalf("calendar: %v", err)
	}

	timedStart := time.Date(2026, 6, 1, 7, 0, 0, 0, time.UTC)
	allDay := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)

	inserts := []struct {
		rowid                                     int
		uuid, summary, startTZ, endTZ             string
		start, end                                float64
		allDayFlag, calendarID, entityType, recur int
		lastModified                              float64
		url, notes                                string
	}{
		{10, "uuid-timed", "Standup", "Europe/Berlin", "Europe/Berlin", goToApple(timedStart), goToApple(timedStart.Add(30 * time.Minute)), 0, 2, 2, 1, goToApple(timedStart), "https://x", "notes"},
		{11, "uuid-allday", "Holiday", "", "", goToApple(allDay), goToApple(allDay.Add(24*time.Hour - time.Second)), 1, 1, 2, 0, 0, "", ""},
		{12, "uuid-reminder", "Task", "", "", goToApple(timedStart), goToApple(timedStart), 0, 1, 1, 0, 0, "", ""},
	}
	for _, it := range inserts {
		_, err := db.Exec(`INSERT INTO CalendarItem
			(ROWID, UUID, summary, start_date, start_tz, end_date, end_tz, all_day,
			 calendar_id, entity_type, has_recurrences, last_modified, url, description)
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			it.rowid, it.uuid, it.summary, it.start, it.startTZ, it.end, it.endTZ,
			it.allDayFlag, it.calendarID, it.entityType, it.recur, it.lastModified, it.url, it.notes)
		if err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	if _, err := db.Exec(`INSERT INTO Location (title, item_owner_id) VALUES ('Room 42', 10)`); err != nil {
		t.Fatalf("location: %v", err)
	}
	return path
}

func TestRead(t *testing.T) {
	path := newTestDB(t)

	r, err := New(Options{Path: path})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()

	snap, err := r.Read(context.Background())
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(snap.Events) != 2 {
		t.Fatalf("got %d events, want 2 (reminders excluded)", len(snap.Events))
	}

	byID := map[string]int{}
	for i, e := range snap.Events {
		byID[e.ID] = i
	}

	timed := snap.Events[byID["uuid-timed"]]
	if timed.Calendar != "Work" || timed.Title != "Standup" {
		t.Errorf("timed event fields = %+v", timed)
	}
	if timed.Location != "Room 42" {
		t.Errorf("Location = %q, want Room 42", timed.Location)
	}
	if !timed.Recurring {
		t.Errorf("expected recurring")
	}
	wantStart := time.Date(2026, 6, 1, 7, 0, 0, 0, time.UTC)
	if !timed.Start.Equal(wantStart) {
		t.Errorf("Start = %s, want instant %s", timed.Start, wantStart)
	}
	if timed.Start.Location().String() != "Europe/Berlin" {
		t.Errorf("Start location = %s, want Europe/Berlin", timed.Start.Location())
	}

	allDay := snap.Events[byID["uuid-allday"]]
	if !allDay.AllDay {
		t.Errorf("expected all-day")
	}
	if allDay.Start.Location() != time.UTC {
		t.Errorf("all-day location = %s, want UTC", allDay.Start.Location())
	}
}

func TestReadAllIgnoresWindow(t *testing.T) {
	path := newTestDB(t)

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open for update: %v", err)
	}
	now := time.Now().UTC()
	for _, item := range []struct {
		rowid      int
		start, end time.Time
	}{
		{10, now.Add(-48 * time.Hour), now.Add(-47 * time.Hour)},
		{11, now.Add(48 * time.Hour), now.Add(49 * time.Hour)},
	} {
		if _, err := db.Exec(`UPDATE CalendarItem SET start_date = ?, end_date = ? WHERE ROWID = ?`,
			goToApple(item.start), goToApple(item.end), item.rowid); err != nil {
			db.Close()
			t.Fatalf("update item %d: %v", item.rowid, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	r, err := New(Options{Path: path, Lookback: time.Hour, Lookahead: time.Hour})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()

	windowed, err := r.Read(context.Background())
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(windowed.Events) != 0 {
		t.Fatalf("windowed read returned %d events, want 0", len(windowed.Events))
	}

	all, err := r.ReadAll(context.Background())
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(all.Events) != 2 {
		t.Fatalf("ReadAll returned %d events, want 2", len(all.Events))
	}
}

func TestReadIncludeFilter(t *testing.T) {
	path := newTestDB(t)
	r, err := New(Options{Path: path, IncludeCalendars: []string{"Work"}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer r.Close()

	snap, err := r.Read(context.Background())
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(snap.Events) != 1 || snap.Events[0].Calendar != "Work" {
		t.Fatalf("expected only Work event, got %+v", snap.Events)
	}
}

func TestReadMissingDatabase(t *testing.T) {
	_, err := New(Options{Path: filepath.Join(t.TempDir(), "nope.sqlitedb")})
	if err == nil {
		t.Fatalf("expected error opening missing database")
	}
}
