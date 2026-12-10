#!/usr/bin/env bash
# Demonstrates the Google Cloud Pub/Sub bridge against the local emulator from
# `make pubsub-up`.
#
# Like scripts/demo-amqp.sh this builds a throwaway Calendar database, publishes
# a change to a topic, then pulls the message back from a subscription through
# the emulator's REST API.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${BIN:-$ROOT/bin/calevents}"

EMULATOR_HOST="${PUBSUB_EMULATOR_HOST:-localhost:8085}"
BASE="http://${EMULATOR_HOST}"
PROJECT="${PUBSUB_PROJECT:-calevents-demo}"
TOPIC="${PUBSUB_TOPIC:-calevents-demo}"
SUBSCRIPTION="${PUBSUB_SUBSCRIPTION:-calevents-demo}"

command -v sqlite3 >/dev/null || { echo "sqlite3 is required" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is required" >&2; exit 1; }

if [[ ! -x "$BIN" ]]; then
  echo "Binary not found, building..." >&2
  (cd "$ROOT" && make build)
fi

# The Pub/Sub client reads this to talk to the emulator instead of production.
export PUBSUB_EMULATOR_HOST="$EMULATOR_HOST"

echo "Waiting for the Pub/Sub emulator at $BASE ..." >&2
ready=""
for _ in $(seq 1 30); do
  if curl -fsS --max-time 5 "$BASE/v1/projects/$PROJECT/topics" >/dev/null 2>&1; then
    ready="yes"
    break
  fi
  sleep 1
done
if [[ -z "$ready" ]]; then
  echo "Pub/Sub emulator is not reachable. Start it with 'make pubsub-up'." >&2
  exit 1
fi

echo "Resetting topic '$TOPIC' and subscription '$SUBSCRIPTION' ..." >&2
curl -s --max-time 5 -X DELETE "$BASE/v1/projects/$PROJECT/subscriptions/$SUBSCRIPTION" >/dev/null 2>&1 || true
curl -s --max-time 5 -X DELETE "$BASE/v1/projects/$PROJECT/topics/$TOPIC" >/dev/null 2>&1 || true
curl -fsS --max-time 5 -X PUT "$BASE/v1/projects/$PROJECT/topics/$TOPIC" \
  -H 'content-type: application/json' -d '{}' >/dev/null
curl -fsS --max-time 5 -X PUT "$BASE/v1/projects/$PROJECT/subscriptions/$SUBSCRIPTION" \
  -H 'content-type: application/json' \
  -d "{\"topic\":\"projects/$PROJECT/topics/$TOPIC\"}" >/dev/null

WORK="$(mktemp -d "${TMPDIR:-/tmp}/calevents-pubsub-demo.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT
DB="$WORK/Calendar.sqlitedb"

now="$(date +%s)"
apple=$((now - 978307200))
start=$((apple + 3600))
end=$((start + 1800))

echo "1. Creating a throwaway Calendar database ..." >&2
sqlite3 "$DB" <<SQL
CREATE TABLE Calendar (ROWID INTEGER PRIMARY KEY, title TEXT);
CREATE TABLE CalendarItem (
  ROWID INTEGER PRIMARY KEY, UUID TEXT, summary TEXT,
  start_date REAL, start_tz TEXT, end_date REAL, end_tz TEXT,
  all_day INTEGER, calendar_id INTEGER, entity_type INTEGER,
  has_recurrences INTEGER, last_modified REAL, url TEXT, description TEXT
);
CREATE TABLE Location (ROWID INTEGER PRIMARY KEY, title TEXT, item_owner_id INTEGER);
INSERT INTO Calendar (ROWID, title) VALUES (1, 'Work');
INSERT INTO CalendarItem
  (ROWID, UUID, summary, start_date, start_tz, end_date, end_tz, all_day,
   calendar_id, entity_type, has_recurrences, last_modified, url, description)
VALUES
  (10, 'demo-event-1', 'Team standup', $start, 'Europe/Berlin', $end, 'Europe/Berlin',
   0, 1, 2, 0, $apple, 'https://meet.example/standup', 'Daily sync');
SQL

CFG="$WORK/config.yaml"
cat > "$CFG" <<EOF
poll_interval: 60s
database_path: "$DB"
state_path: "$WORK/state.json"
emit_mode: changes
emit_stdout: true
log_level: warn
pubsub_project: "$PROJECT"
pubsub_topic: "$TOPIC"
EOF

echo "2. Establishing a baseline (nothing is published yet) ..." >&2
"$BIN" -config "$CFG" -once

echo "3. Updating one event and adding another ..." >&2
sqlite3 "$DB" <<SQL
UPDATE CalendarItem
   SET summary = 'Team standup (moved)', start_date = $((start + 1800)),
       end_date = $((end + 1800)), last_modified = $((apple + 60))
 WHERE UUID = 'demo-event-1';
INSERT INTO CalendarItem
  (ROWID, UUID, summary, start_date, start_tz, end_date, end_tz, all_day,
   calendar_id, entity_type, has_recurrences, last_modified, url, description)
VALUES
  (11, 'demo-event-2', 'Design review', $((start + 7200)), 'Europe/Berlin',
   $((start + 10800)), 'Europe/Berlin', 0, 1, 2, 0, $((apple + 60)), '', '');
SQL

echo "4. Polling again; detected changes are printed and published ..." >&2
"$BIN" -config "$CFG" -once

echo >&2
echo "5. Pulling messages back from subscription '$SUBSCRIPTION' ..." >&2
RESP="$(curl -fsS --max-time 15 -X POST \
  "$BASE/v1/projects/$PROJECT/subscriptions/$SUBSCRIPTION:pull" \
  -H 'content-type: application/json' -d '{"maxMessages":10}')"

if command -v jq >/dev/null; then
  printf '%s' "$RESP" | jq '[.receivedMessages[]? | .message.data | @base64d | fromjson]'
elif command -v python3 >/dev/null; then
  printf '%s' "$RESP" | python3 -c 'import base64,json,sys; d=json.load(sys.stdin); print(json.dumps([json.loads(base64.b64decode(m["message"]["data"])) for m in d.get("receivedMessages", [])], indent=2))'
else
  printf '%s\n' "$RESP"
fi

echo >&2
echo "Done. Emulator: $EMULATOR_HOST (project $PROJECT); tear down with 'make pubsub-down'." >&2
