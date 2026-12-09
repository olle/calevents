# CalendarPoll

A small Go daemon that polls a macOS user's calendars on a schedule, detects
what changed since the previous poll, and emits the changes as JSON — to stdout
and/or an HTTP webhook. Other integrations can react to those events (sync,
notifications, automation, index building, etc.).

The first poll establishes a **baseline** (stored as a checksum state file) and
emits nothing by default. Every subsequent poll diffs the current event set
against that state and reports `added`, `updated`, and `removed` items.

## How it works

```
            +-----------+      +--------+      +---------+     +----------+
schedule -> |  Reader   | ->   |  Diff  | ->   | Emitter | --> | stdout   |
            | (SQLite)  |      | (hash) |      |         | --> | webhook  |
            +-----------+      +--------+      +---------+     +----------+
                  |                 |
                  |          +-------------+
                  +--------> | state file  |
                             | (checksums) |
                             +-------------+
```

* **Reader** is an interface (`internal/calendar.Reader`). The current
  implementation reads the macOS Calendar SQLite database directly. A native
  EventKit reader can be dropped in later without touching the diff, state, or
  emit layers.
* **Diff** computes a SHA-256 hash of each normalized event and compares the
  current snapshot with the persisted previous snapshot.
* **State** is a JSON file mapping event ID → event + hash, written atomically.
* **Emitters** stream NDJSON to stdout and optionally POST a batch to a webhook.

## Quick start

```sh
make build        # compiles bin/calendarpoll
make demo         # builds, then shows a detection on stdout (safe DB copy)
make run          # builds, then runs the live polling loop
```

Or build directly:

```sh
go build -o calendarpoll ./cmd/calendarpoll
```

Detections are written to **stdout**; logs go to **stderr**. So the following
shows only what was detected:

```sh
./bin/calendarpoll | jq .
```

The SQLite reader uses the pure-Go `modernc.org/sqlite` driver, so `CGO_ENABLED=0`
builds work.

## macOS permissions

Reading `~/Library/Group Containers/group.com.apple.calendar/Calendar.sqlitedb`
is protected by TCC. The process (your terminal, or the `calendarpoll` binary
when run as a launchd agent) needs **Full Disk Access**:

System Settings → Privacy & Security → Full Disk Access.

The database is opened **read-only** (`mode=ro`, `query_only`), so CalendarPoll
never mutates your calendars.

## Usage

```sh
cp config.example.yaml calendar-poll.yaml
./bin/calendarpoll                 # run the polling loop (uses ./calendar-poll.yaml)
./bin/calendarpoll -config /path/to/config.yaml
./bin/calendarpoll -once           # single poll, then exit (good for cron)
./bin/calendarpoll -stats          # only per-calendar change statistics (overrides emit_mode)
./bin/calendarpoll -version
```

With no config file present, the tool runs on built-in defaults (auto-detected
database and state paths, 30s interval, file watching enabled, detailed changes
to stdout). The first poll establishes a silent baseline; detections appear on
stdout as calendars change.

### Example: run every 60s as a launchd agent

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN"
  "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.example.calendarpoll</string>
  <key>ProgramArguments</key>
  <array>
    <string>/usr/local/bin/calendarpoll</string>
    <string>-config</string>
    <string>/usr/local/etc/calendar-poll.yaml</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>/tmp/calendarpoll.out</string>
  <key>StandardErrorPath</key><string>/tmp/calendarpoll.err</string>
</dict>
</plist>
```

Grant Full Disk Access to the installed binary, then `launchctl load` the plist.

## Configuration

See [`config.example.yaml`](config.example.yaml). All keys are optional; an
absent file means built-in defaults (60s poll interval, auto-detected DB and
state paths, stdout output).

Durations use Go syntax: `30s`, `5m`, `1h`.

`emit_mode` selects what is published:

* `changes` (default) — the full event for every change.
* `stats` — only aggregate counts, grouped by calendar. Useful when a consumer
  just needs "how much changed where" without event details.

## Output format

### `emit_mode: changes`

stdout is newline-delimited JSON, one object per change:

```json
{
  "type": "updated",
  "event": {
    "id": "58D28DD3-282C-4E4C-86AE-51D6210703D3",
    "calendar": "Work",
    "title": "Standup",
    "location": "Room 42",
    "start": "2026-06-01T09:00:00+02:00",
    "end": "2026-06-01T09:30:00+02:00",
    "all_day": false,
    "recurring": true,
    "last_modified": "2026-05-30T12:00:00Z"
  },
  "previous": { "...": "the prior event" },
  "detected_at": "2026-06-01T07:00:00Z",
  "poll_id": "1796743788996477000"
}
```

The webhook receives one POST per poll that has changes:

```json
{
  "poll_id": "1796743788996477000",
  "detected_at": "2026-06-01T07:00:00Z",
  "count": 2,
  "changes": [ /* change objects as above */ ]
}
```

### `emit_mode: stats`

No per-event objects are emitted. Once per poll that has changes, a single
summary is written to stdout (one JSON line) and/or POSTed to the webhook. The
counts are grouped by calendar:

```json
{
  "mode": "stats",
  "poll_id": "1796743788996477000",
  "detected_at": "2026-06-01T07:00:00Z",
  "total": 5,
  "calendars": [
    { "calendar": "Home", "added": 1, "updated": 0, "removed": 0, "total": 1 },
    { "calendar": "Work", "added": 2, "updated": 1, "removed": 1, "total": 4 }
  ]
}
```

In stats mode the webhook receives the summary object directly (no `changes`
array). Delivery is **at-least-once**: if emission fails, the state is not
advanced, so the same changes are retried on the next poll.

## Performance and latency

A poll reads every tracked item, hashes it, diffs against state, and rewrites the
state file. On a calendar of ~18k events this is roughly 0.15-0.2s per poll (the
SQL query itself is ~50ms). Timezone lookups are cached, which removed the
previous per-row zoneinfo overhead.

With file watching enabled (default), CalendarPoll watches the Calendar database
directory and polls as soon as the database/WAL changes, debounced by
`watch_debounce` (default `250ms`). `poll_interval` (default `30s`) remains as a
safety-net poll in case a filesystem event is missed. Set `watch: false` to rely
on interval polling only.

## Notes and limitations

* **Recurring events.** CalendarPoll tracks the stored calendar items (recurring
  masters plus detached exceptions), not every expanded occurrence. A change to
  a recurring series is reported against its master item.
* **Window filters** (`lookback`/`lookahead`) filter on the item's stored start
  date. Because recurring masters can have old start dates, leaving both at `0s`
  is recommended.
* **All-day events** are anchored in UTC; timed events keep their stored
  timezone.
* State can be deleted at any time to re-establish a baseline on the next poll.

## Tests

```sh
go test ./...
```
