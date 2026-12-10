#!/usr/bin/env bash
# Demonstrates the Kafka bridge against the local broker from `make kafka-up`.
#
# Like the other demo scripts this builds a throwaway Calendar database,
# publishes changes to a topic, then reads them back from the beginning.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${BIN:-$ROOT/bin/calevents}"

CONTAINER="${KAFKA_CONTAINER:-calevents-kafka}"
BROKERS="${KAFKA_BROKERS:-localhost:9092}"
TOPIC="${KAFKA_TOPIC:-calevents-demo}"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 1; }
command -v sqlite3 >/dev/null || { echo "sqlite3 is required" >&2; exit 1; }

if [[ ! -x "$BIN" ]]; then
  echo "Binary not found, building..." >&2
  (cd "$ROOT" && make build)
fi

if ! docker inspect -f '{{.State.Running}}' "$CONTAINER" >/dev/null 2>&1; then
  echo "Kafka container '$CONTAINER' is not running. Start it with 'make kafka-up'." >&2
  exit 1
fi

kafka_cli() {
  docker exec "$CONTAINER" "$KAFKA_BIN/$1" --bootstrap-server localhost:9092 "${@:2}"
}

echo "Waiting for Kafka at localhost:9092 ..." >&2
ready=""
for _ in $(seq 1 60); do
  if docker exec "$CONTAINER" "$KAFKA_BIN/kafka-broker-api-versions.sh" \
    --bootstrap-server localhost:9092 >/dev/null 2>&1; then
    ready="yes"
    break
  fi
  sleep 1
done
if [[ -z "$ready" ]]; then
  echo "Kafka is not reachable. Start it with 'make kafka-up'." >&2
  exit 1
fi

echo "Resetting topic '$TOPIC' ..." >&2
kafka_cli kafka-topics.sh --delete --topic "$TOPIC" >/dev/null 2>&1 || true
for _ in $(seq 1 20); do
  if ! kafka_cli kafka-topics.sh --list 2>/dev/null | grep -qx "$TOPIC"; then
    break
  fi
  sleep 0.5
done
kafka_cli kafka-topics.sh --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null

WORK="$(mktemp -d "${TMPDIR:-/tmp}/calevents-kafka-demo.XXXXXX")"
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
kafka_brokers: ["$BROKERS"]
kafka_topic: "$TOPIC"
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
echo "5. Reading messages back from topic '$TOPIC' ..." >&2
RESP="$(kafka_cli kafka-console-consumer.sh \
  --topic "$TOPIC" --from-beginning --max-messages 2 --timeout-ms 15000 2>/dev/null || true)"

if command -v jq >/dev/null; then
  printf '%s\n' "$RESP" | jq -s '.'
elif command -v python3 >/dev/null; then
  printf '%s\n' "$RESP" | python3 -c 'import json,sys; print(json.dumps([json.loads(l) for l in sys.stdin if l.strip()], indent=2))'
else
  printf '%s\n' "$RESP"
fi

echo >&2
echo "Done. Tear down with 'make kafka-down'." >&2
