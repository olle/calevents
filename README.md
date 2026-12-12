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
- **Optional full sweeps** — periodically reconcile older events outside the configured time window.
- **Configurable** — filter calendars, limit time window, control first-run behavior.
- **Script-friendly output** — NDJSON on stdout, logs on stderr.
- **Webhook-ready** — POST a batch of changes (or stats) per poll.
- **AMQP bridge** — publish each change (or stats summary) straight to a RabbitMQ queue.
- **Pub/Sub bridge** — publish each change (or stats summary) to a Google Cloud Pub/Sub topic.
- **Kafka bridge** — publish each change (or stats summary) to a Kafka topic.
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

`-stats` overrides the configured modes to `stats` only.

Try periodic full sweeps without editing the config:

```sh
./bin/calevents -sweep
```

`-sweep` overrides the configured `sweep` value (`-sweep=false` disables it). Combined with `-once`, it performs a single full sweep immediately.

## Configuration

CalEvents loads `./calevents.yaml` by default. If no config file is present, built-in defaults are used.

```yaml
# Which calendars to track (exact names). Empty include list means all.
include_calendars: ["Work", "Personal"]
exclude_calendars: ["Birthdays"]

# Track only events whose start falls in this window (0s = no limit).
lookback: 168h      # 7 days back
lookahead: 720h     # 30 days ahead

# What to emit: any of changes, stats. A scalar or a list; enable both at once.
emit_mode: [changes]  # e.g. [changes, stats]
emit_on_first_poll: true
include_removed: true
emit_stdout: true

# Optional webhook (receives one JSON payload per poll with changes)
webhook_url: "https://example.com/calendar-hook"
webhook_timeout: 10s
webhook_headers:
  Authorization: "Bearer <token>"

# Optional AMQP bridge (RabbitMQ 4.x). Disabled unless amqp_url is set.
# Default exchange + a declared durable queue; see the AMQP section below.
# amqp_url: "amqp://guest:guest@localhost:5672/"
# amqp_queue: calevents
# amqp_exchange: ""        # empty = default exchange
# amqp_routing_key: ""     # empty = amqp_queue (custom exchanges only)
# amqp_declare_queue: true
# amqp_queue_durable: true
# amqp_persistent: true

# Optional Google Cloud Pub/Sub bridge (disabled unless pubsub_project is set).
# The topic must already exist; see the Pub/Sub section below.
# pubsub_project: "my-gcp-project"
# pubsub_topic: calevents
# pubsub_ordering_key: ""            # optional message ordering
# pubsub_credentials_file: ""        # empty = application default credentials

# Optional Kafka bridge (disabled unless kafka_brokers is set).
# The topic must already exist; see the Kafka section below.
# kafka_brokers: ["localhost:9092"]
# kafka_topic: calevents
# kafka_client_id: calevents
# kafka_username: ""                 # optional SASL/PLAIN
# kafka_password: ""
# kafka_tls: false

# Scheduling
poll_interval: 30s  # regular poll / safety net
watch: true         # poll immediately when Calendar DB changes
watch_debounce: 250ms
sweep: false        # full sweep after ~1m, then up to 3x per 24h

# Paths / logging
database_path: ""   # auto-detect macOS Calendar DB
state_path: ""      # default: ~/Library/Application Support/calevents/state.json
log_level: info     # debug | info | warn | error
```

See [`config.example.yaml`](config.example.yaml) for the full template.

## Output

Enable one or both modes with `emit_mode: [changes, stats]`. Messages are
self-describing, so both can share a destination: change messages carry a
`type` of `added`, `updated`, or `removed`, while stats summaries carry
`"mode": "stats"`.

### Change mode (`changes`)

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

### Stats mode (`stats`)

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

### AMQP bridge

The AMQP bridge is **optional** and disabled by default. It activates only when
`amqp_url` is set; all other `amqp_*` keys are ignored while it is empty.

```yaml
amqp_url: "amqp://guest:guest@localhost:5672/"
# Everything below is optional and shows the defaults:
amqp_queue: calevents
amqp_exchange: ""
amqp_routing_key: ""
amqp_declare_queue: true
amqp_queue_durable: true
amqp_persistent: true
```

| Option | Default | Description |
| --- | --- | --- |
| `amqp_url` | `""` | AMQP 0-9-1 URL (`amqp://` or `amqps://`). Setting it enables the bridge. The vhost and credentials live in the URL, e.g. `amqp://user:pass@host:5672/vhost`. |
| `amqp_queue` | `calevents` | Destination queue. With the default exchange this is also the routing key. Required (non-empty) when the bridge is enabled. |
| `amqp_exchange` | `""` | Target exchange. Empty uses the **default exchange**, which routes directly to `amqp_queue`. Set a name to publish via an existing exchange instead; it is not created. |
| `amqp_routing_key` | `""` | Routing key for a custom `amqp_exchange`; empty falls back to `amqp_queue`. Only valid with a custom exchange — the default exchange always routes by queue name. |
| `amqp_declare_queue` | `true` | Declare `amqp_queue` on connect (and bind it to `amqp_exchange` with the routing key when an exchange is set). Set `false` to leave topology to external tooling; publishing then assumes the queue/binding already exists. |
| `amqp_queue_durable` | `true` | Declared queue survives broker restarts. Only used when `amqp_declare_queue` is true. |
| `amqp_persistent` | `true` | Mark messages persistent (delivery mode 2) so they survive broker restarts when in a durable queue. Set `false` for throughput at the cost of losing buffered messages on restart. |

In `changes` mode each change is published as its own JSON message (with a
`type`/`message_id`); in `stats` mode the summary is a single message. The
connection is opened lazily and re-established automatically. If a publish
fails, state is not advanced, so the change is retried on the next poll
(at-least-once delivery). `guest`/`guest` works for a local RabbitMQ but can
only connect over localhost; use a dedicated user for other hosts.

#### Try it with Docker

An optional `docker-compose.yml` runs RabbitMQ 4 with the management UI, and a
demo publishes a synthetic calendar change through a direct exchange and reads
it back from the bound queue — no real calendar access required.

```sh
make up          # start RabbitMQ (AMQP :5672, management UI :15672)
make demo-amqp   # create a change, publish it, read it back from the queue
make down        # stop and remove the container (volume is kept)
```

The management UI is at <http://localhost:15672> (`guest`/`guest`), where you can
inspect the `calevents-demo` exchange, queue, and messages.

### Pub/Sub bridge

The Pub/Sub bridge is **optional** and disabled by default. It activates only
when `pubsub_project` is set; all other `pubsub_*` keys are ignored while it is
empty.

```yaml
pubsub_project: "my-gcp-project"
# Everything below is optional and shows the defaults:
pubsub_topic: calevents
pubsub_ordering_key: ""
pubsub_credentials_file: ""
```

| Option | Default | Description |
| --- | --- | --- |
| `pubsub_project` | `""` | GCP project ID. Setting it enables the bridge. |
| `pubsub_topic` | `calevents` | Target topic. Required (non-empty) when the bridge is enabled. The topic must already exist — it is not created. |
| `pubsub_ordering_key` | `""` | Optional message ordering key. When set, messages carrying the key are delivered in order, and the topic must have message ordering enabled. Leave empty to let Pub/Sub order messages arbitrarily. |
| `pubsub_credentials_file` | `""` | Optional service account JSON key (supports `~`). Empty uses Application Default Credentials. Unnecessary when `PUBSUB_EMULATOR_HOST` points at the emulator. |

In `changes` mode each change is published as its own JSON message carrying
`type` and `event_id` attributes; in `stats` mode the summary is a single
message with a `type` attribute of `stats`. The client is opened lazily and
re-established automatically after failures. If a publish fails, state is not
advanced, so the change is retried on the next poll (at-least-once delivery).

#### Try it with Docker

The optional `docker-compose.yml` also runs the Google Cloud Pub/Sub emulator
(under the `pubsub` profile). A demo publishes a synthetic calendar change to a
topic and pulls it back from a subscription — no real Calendar or GCP access
required.

```sh
make pubsub-up     # start the Pub/Sub emulator (gRPC + REST on :8085)
make demo-pubsub   # create a topic/subscription, publish a change, pull it back
make pubsub-down   # stop and remove the emulator container
```

The demo drives the emulator through its REST API at <http://localhost:8085>.
Set `PUBSUB_EMULATOR_HOST` (default `localhost:8085`) to point `calevents`
directly at the emulator instead of production.

### Kafka bridge

The Kafka bridge is **optional** and disabled by default. It activates only when
`kafka_brokers` is non-empty; all other `kafka_*` keys are ignored while it is
empty.

```yaml
kafka_brokers: ["localhost:9092"]
# Everything below is optional and shows the defaults:
kafka_topic: calevents
kafka_client_id: calevents
kafka_username: ""
kafka_password: ""
kafka_tls: false
```

| Option | Default | Description |
| --- | --- | --- |
| `kafka_brokers` | `[]` | Bootstrap servers as a list of `host:port` entries. Non-empty enables the bridge. |
| `kafka_topic` | `calevents` | Target topic. Required (non-empty) when the bridge is enabled. The topic must already exist — it is not created. |
| `kafka_client_id` | `calevents` | Client ID sent to the brokers. |
| `kafka_username` | `""` | Optional username. When set, the bridge authenticates with SASL/PLAIN. |
| `kafka_password` | `""` | Password for SASL/PLAIN (used with `kafka_username`). |
| `kafka_tls` | `false` | Enable TLS for broker connections. |

In `changes` mode each change is published as its own JSON message; message
headers carry `type`, `event_id`, and `poll_id`, and the message key is the
calendar name so a calendar's changes stay ordered within a partition. In
`stats` mode the summary is a single message with a `type` header of `stats`.
Produce requests wait for all in-sync replicas (`acks=all`). The writer is
created lazily and re-established automatically after failures. If a publish
fails, state is not advanced, so the change is retried on the next poll
(at-least-once delivery).

#### Try it with Docker

The optional `docker-compose.yml` also runs a single-node Apache Kafka broker
(KRaft, under the `kafka` profile). A demo publishes a synthetic calendar change
to a topic and reads it back from the beginning — no real Calendar or Kafka
cluster required.

```sh
make kafka-up     # start Kafka in Docker (PLAINTEXT on :9092)
make demo-kafka   # create a topic, publish changes, read them back
make kafka-down   # stop and remove the Kafka container
```

The demo talks to the broker at `localhost:9092` and uses the `kafka-*` tools
inside the container to create the topic and consume the messages.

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
- **Sweeps are opt-in.** With `sweep: true`, a full read runs about a minute after startup and then every 8 hours (up to three per 24 hours). It ignores `lookback`/`lookahead`, emits corrections to older events, and keeps swept events tracked after they leave the regular window. The first sweep suppresses historical additions (updates and removals are still reported).
- **Time window filters use event start time.** Recurring masters may have old start dates; leave `lookback`/`lookahead` at `0s` if you want to track everything.
- **Recurring events** are tracked as stored items (masters/exceptions), not expanded occurrences.
- **All-day events** are anchored in UTC; timed events keep their stored timezone.
- **Delivery is at-least-once** when emitters fail.

## Development

The project pins its Go toolchain with [mise](https://mise.jdx.dev/). Install
mise once, allow this project's config, and you are done:

```sh
mise trust         # allow this project's .mise.toml (first time only)
```

The Go-related `make` targets (`build`, `test`, `vet`, `fmt`) depend on the
`toolchain` target, which runs `mise install` for the pinned version and then
invokes Go through `mise exec`. You can also run that step on its own:

```sh
make toolchain
```

If mise is not installed, the targets fall back to the `go`/`gofmt` on your
`PATH`. For direct Go commands, use `mise exec --` (e.g. `mise exec -- go version`).

```sh
make help          # list all targets
make build
make test
make vet
make demo          # change detection against a copy of your real Calendar DB
make up            # start RabbitMQ in Docker
make demo-amqp     # AMQP publish/consume demo (self-contained)
make down          # stop RabbitMQ
make pubsub-up     # start the Pub/Sub emulator in Docker
make demo-pubsub   # Pub/Sub publish/pull demo (self-contained)
make pubsub-down   # stop the Pub/Sub emulator
make kafka-up      # start Kafka in Docker
make demo-kafka    # Kafka publish/consume demo (self-contained)
make kafka-down    # stop Kafka
```

The SQLite reader uses `modernc.org/sqlite`, so normal `go build` / `CGO_ENABLED=0` builds work.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE)
for copyright attribution. Third-party dependencies retain their own licenses.
