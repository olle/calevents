#!/usr/bin/env bash
# Demonstrates the AMQP bridge against the local RabbitMQ from `make up`.
#
# Unlike scripts/demo.sh this does not touch your real calendars: it builds a
# throwaway Calendar database, publishes a change through a direct exchange,
# then reads the queued message back via the management HTTP API.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${BIN:-$ROOT/bin/calevents}"

AMQP_URL="${AMQP_URL:-amqp://guest:guest@localhost:5672/}"
MGMT_URL="${MGMT_URL:-http://localhost:15672}"
AUTH="guest:guest"
VHOST="%2F"
EXCHANGE="${EXCHANGE:-calevents-demo}"
QUEUE="${QUEUE:-calevents-demo}"
ROUTING_KEY="${ROUTING_KEY:-events}"

command -v sqlite3 >/dev/null || { echo "sqlite3 is required" >&2; exit 1; }
command -v curl >/dev/null || { echo "curl is required" >&2; exit 1; }

if [[ ! -x "$BIN" ]]; then
  echo "Binary not found, building..." >&2
  (cd "$ROOT" && make build)
fi

api() { curl -fsS -u "$AUTH" "$@"; }

echo "Waiting for RabbitMQ at $MGMT_URL ..." >&2
ready=""
for _ in $(seq 1 30); do
  if curl -fsS -u "$AUTH" "$MGMT_URL/api/overview" >/dev/null 2>&1; then
    ready="yes"
    break
  fi
  sleep 1
done
if [[ -z "$ready" ]]; then
  echo "RabbitMQ is not reachable. Start it with 'make up' (or set MGMT_URL)." >&2
  exit 1
fi

echo "Declaring exchange '$EXCHANGE' and resetting queue '$QUEUE' ..." >&2
api -X PUT -H 'content-type: application/json' \
  -d '{"type":"direct","durable":true}' \
  "$MGMT_URL/api/exchanges/$VHOST/$EXCHANGE" >/dev/null
curl -s -u "$AUTH" -X DELETE "$MGMT_URL/api/queues/$VHOST/$QUEUE" >/dev/null 2>&1 || true

WORK="$(mktemp -d "${TMPDIR:-/tmp}/calevents-amqp-demo.XXXXXX")"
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
amqp_url: "$AMQP_URL"
amqp_exchange: "$EXCHANGE"
amqp_routing_key: "$ROUTING_KEY"
amqp_queue: "$QUEUE"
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
echo "5. Reading messages back from queue '$QUEUE' ..." >&2
RESP="$(api -X POST -H 'content-type: application/json' \
  -d '{"count":10,"ackmode":"ack_requeue_false","encoding":"auto"}' \
  "$MGMT_URL/api/queues/$VHOST/$QUEUE/get")"

if command -v jq >/dev/null; then
  printf '%s' "$RESP" | jq '[.[] | .payload | fromjson]'
elif command -v python3 >/dev/null; then
  printf '%s' "$RESP" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(json.dumps([json.loads(m["payload"]) for m in d], indent=2))'
else
  printf '%s\n' "$RESP"
fi

echo >&2
echo "Done. Browse the broker at $MGMT_URL (guest/guest); tear down with 'make down'." >&2
