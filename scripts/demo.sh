#!/usr/bin/env bash
# Demonstrates change detection without touching your real calendars: it copies
# the Calendar database to a temp directory, establishes a baseline, edits one
# item in the copy, then runs another poll so the detection appears on stdout.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${BIN:-$ROOT/bin/calendarpoll}"
DB_NAME="Calendar.sqlitedb"
SRC="$HOME/Library/Group Containers/group.com.apple.calendar"

if [[ ! -x "$BIN" ]]; then
  echo "Binary not found, building..." >&2
  (cd "$ROOT" && make build)
fi

if [[ ! -f "$SRC/$DB_NAME" ]]; then
  echo "Calendar database not found at: $SRC/$DB_NAME" >&2
  exit 1
fi

WORK="$(mktemp -d "${TMPDIR:-/tmp}/calendarpoll-demo.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

cp "$SRC/$DB_NAME" "$WORK/$DB_NAME"
[[ -f "$SRC/$DB_NAME-wal" ]] && cp "$SRC/$DB_NAME-wal" "$WORK/$DB_NAME-wal"
[[ -f "$SRC/$DB_NAME-shm" ]] && cp "$SRC/$DB_NAME-shm" "$WORK/$DB_NAME-shm"

CFG="$WORK/config.yaml"
cat > "$CFG" <<EOF
poll_interval: 60s
database_path: $WORK/$DB_NAME
state_path: $WORK/state.json
emit_mode: changes
emit_stdout: true
log_level: warn
EOF

echo "1. Establishing baseline (stdout intentionally stays empty)..." >&2
"$BIN" -config "$CFG" -once

echo "2. Editing one event in the copied database..." >&2
sqlite3 "$WORK/$DB_NAME" "UPDATE CalendarItem SET summary = COALESCE(summary, '') || ' (edited)' WHERE ROWID = (SELECT ROWID FROM CalendarItem WHERE entity_type = 2 ORDER BY ROWID LIMIT 1);"

echo "3. Polling again; detection below is stdout ---------------------------" >&2
"$BIN" -config "$CFG" -once
