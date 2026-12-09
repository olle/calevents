# CalEvents

`calevents` watches your macOS Calendar database and emits calendar changes as clean JSON.

It is a small, dependency-light daemon you can pipe into scripts, forward to a webhook, or run as a local automation primitive. No calendar sync service, no UI, no magic — just a fast local poller with change detection.

## Why

macOS Calendar stores events locally, but reacting to changes is surprisingly awkward. CalEvents turns that local state into a simple event stream:

- detect **added**, **updated**, and **removed** calendar items
- emit one JSON object per change (NDJSON) or a per-calendar stats summary
- trigger downstream automation via stdout or HTTP webhook
- run continuously with file watching, or once for cron/launchd

## Highlights

- **Native macOS source** — reads the Calendar SQLite database directly (read-only).
- **Change detection** — hashes normalized event data and diffs against persisted state.
- **Near-real-time** — watches the Calendar DB/WAL for changes, with a poll interval as safety net.
- **Configurable** — filter calendars, limit time window, control first-run behavior.
- **Script-friendly output** — NDJSON on stdout, logs on stderr.
- **Webhook-ready** — POST a batch of changes (or stats) per poll.
- **Pure Go** — builds with `CGO_ENABLED=0`.

## Quick start

```sh
make build
./bin/calevents --help
```

Run with defaults (auto-detect Calendar DB, watch enabled, 30s safety-net poll, JSON changes to stdout):

```sh
./bin/calevents
```

Show only detected changes:

```sh
./bin/calevents | jq .
```

Run one poll and exit (useful for cron/launchd):

```sh
./bin/calevents -once
```

Get only per-calendar counts:

```sh
./bin/calevents -stats
```

## Configuration

CalEvents loads `./calevents.yaml` by default. If no config file is present, built-in defaults are used.

```yaml
# Which calendars to track (exact names). Empty include list means all.
include_calendars: ["Work", "Personal"]
exclude_calendars: ["Birthdays"]

# Track only events whose start falls in this window (0s = no limit).
lookback: 168h      # 7 days back
lookahead: 720h     # 30 days ahead

# What to emit
emit_mode: changes  # changes | stats
emit_on_first_poll: true
include_removed: true
emit_stdout: true

# Optional webhook (receives one JSON payload per poll with changes)
webhook_url: "https://example.com/calendar-hook"
webhook_timeout: 10s
webhook_headers:
  Authorization: "Bearer <token>"

# Scheduling
poll_interval: 30s  # regular poll / safety net
watch: true         # poll immediately when Calendar DB changes
watch_debounce: 250ms

# Paths / logging
database_path: ""   # auto-detect macOS Calendar DB
state_path: ""      # default: ~/Library/Application Support/calevents/state.json
log_level: info     # debug | info | warn | error
```

See [`config.example.yaml`](config.example.yaml) for the full template.

## Output

### Change mode (`emit_mode: changes`)

Each detected change is emitted as one JSON line to stdout:

```json
{"type":"updated","event":{"id":"...","calendar":"Work","title":"Design review","location":"Zoom","start":"2026-06-10T13:00:00Z","end":"2026-06-10T14:00:00Z","all_day":false,"url":"","notes":"","last_modified":"2026-06-09T18:12:03Z"},"previous":{...},"detected_at":"2026-06-09T18:12:10Z","poll_id":"..."}
```

Change types:

- `added` — event appeared since the previous poll
- `updated` — event exists but tracked fields changed (`previous` includes the old event)
- `removed` — event disappeared since the previous poll

Webhook payload (changes mode):

```json
{
  "poll_id": "...",
  "detected_at": "2026-06-09T18:12:10Z",
  "count": 2,
  "changes": [ ... ]
}
```

### Stats mode (`emit_mode: stats`)

Emits one summary object per poll with changes:

```json
{
  "mode": "stats",
  "poll_id": "...",
  "detected_at": "2026-06-09T18:12:10Z",
  "total": 5,
  "calendars": [
    { "calendar": "Home", "added": 1, "updated": 0, "removed": 0, "total": 1 },
    { "calendar": "Work", "added": 2, "updated": 1, "removed": 1, "total": 4 }
  ]
}
```

## How it works

```text
Calendar DB/WAL change or poll interval
                |
                v
        +---------------+      +-----------+      +-----------+
        | SQLite reader | ---> | diff/hash | ---> |  emitter  | --> stdout (NDJSON)
        |   (read-only) |      |  vs state |      |           | --> webhook (JSON)
        +---------------+      +-----------+      +-----------+
                                      |
                                      v
                               state.json (atomic)
```

- The reader loads tracked calendar items from macOS Calendar's SQLite DB.
- Each event is normalized and hashed (SHA-256).
- The hash map is compared with the previous state file.
- Detected changes are emitted, then state is saved atomically.
- If emission fails, state is not advanced (so changes are retried on the next poll).

## macOS permissions

Reading Calendar's database requires **Full Disk Access** for the process running `calevents` (Terminal, iTerm, or the `calevents` binary under launchd):

**System Settings → Privacy & Security → Full Disk Access**

CalEvents opens the database read-only and never modifies your calendars.

## Run as a launchd agent

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN"
  "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>com.example.calevents</string>
  <key>ProgramArguments</key>
  <array>
    <string>/usr/local/bin/calevents</string>
    <string>-config</string>
    <string>/usr/local/etc/calevents.yaml</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>/tmp/calevents.out</string>
  <key>StandardErrorPath</key><string>/tmp/calevents.err</string>
</dict>
</plist>
```

## Notes

- **First run is a baseline by default.** Set `emit_on_first_poll: true` to emit the current window as `added` changes.
- **Time window filters use event start time.** Recurring masters may have old start dates; leave `lookback`/`lookahead` at `0s` if you want to track everything.
- **Recurring events** are tracked as stored items (masters/exceptions), not expanded occurrences.
- **All-day events** are anchored in UTC; timed events keep their stored timezone.
- **Delivery is at-least-once** when emitters fail.

## Development

```sh
make build
make test
make vet
make demo
```

The SQLite reader uses `modernc.org/sqlite`, so normal `go build` / `CGO_ENABLED=0` builds work.
