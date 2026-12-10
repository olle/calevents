package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"calevents/internal/calendar/sqlitedb"
	"calevents/internal/config"
	"calevents/internal/emit"
	"calevents/internal/poller"
	"calevents/internal/watch"
)

// version is overridable at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "calevents:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		configPath  string
		once        bool
		statsOnly   bool
		showVersion bool
	)
	flag.Usage = func() {
		out := flag.CommandLine.Output()
		fmt.Fprintln(out, "calevents — watch macOS Calendar and emit changes as JSON")
		fmt.Fprintln(out)
		fmt.Fprintf(out, "Usage:\n  %s [flags]\n\nFlags:\n", os.Args[0])
		flag.PrintDefaults()
		fmt.Fprintln(out, `
Config (calevents.yaml):
  # Calendars and time window
  include_calendars: ["Work", "Personal"]   # empty = all calendars
  exclude_calendars: ["Birthdays"]
  lookback: 168h                            # ignore events starting >7d ago
  lookahead: 720h                           # ignore events starting >30d ahead

  # Output
  emit_mode: changes                        # changes | stats
  emit_on_first_poll: true                  # emit current window on first run
  emit_stdout: true
  webhook_url: "https://example.com/hook"

  # AMQP bridge (optional; disabled unless amqp_url is set)
  amqp_url: "amqp://guest:guest@localhost:5672/"
  amqp_queue: calevents                     # default exchange routes by queue
  amqp_exchange: ""                         # empty = default exchange
  amqp_routing_key: ""                      # custom exchanges only
  amqp_declare_queue: true
  amqp_queue_durable: true
  amqp_persistent: true

  # Google Cloud Pub/Sub bridge (optional; disabled unless pubsub_project is set)
  pubsub_project: "my-gcp-project"
  pubsub_topic: calevents                    # must already exist
  pubsub_ordering_key: ""                    # optional message ordering
  pubsub_credentials_file: ""                # empty = application default creds

  # Kafka bridge (optional; disabled unless kafka_brokers is set)
  kafka_brokers: ["localhost:9092"]          # bootstrap servers (host:port)
  kafka_topic: calevents                     # must already exist
  kafka_client_id: calevents
  kafka_username: ""                         # optional SASL/PLAIN
  kafka_password: ""
  kafka_tls: false

  # Scheduling
  poll_interval: 30s
  watch: true                               # poll immediately on Calendar DB changes`)
	}
	flag.StringVar(&configPath, "config", "", "path to YAML config (default: ./"+config.DefaultConfigFile+" if present)")
	flag.BoolVar(&once, "once", false, "run a single poll and exit")
	flag.BoolVar(&statsOnly, "stats", false, "only notify the statistics of changes (counts per calendar), not individual events")
	flag.BoolVar(&showVersion, "version", false, "print version and exit")
	flag.Parse()

	if showVersion {
		fmt.Println("calevents", version)
		return nil
	}

	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	if statsOnly {
		cfg.EmitMode = emit.ModeStats
	}

	logger := newLogger(cfg.LogLevel)
	logger.Debug("configuration loaded",
		"database", cfg.DatabasePath,
		"state", cfg.StatePath,
		"interval", cfg.PollInterval,
	)

	reader, err := sqlitedb.New(sqlitedb.Options{
		Path:             cfg.DatabasePath,
		IncludeCalendars: cfg.IncludeCalendars,
		ExcludeCalendars: cfg.ExcludeCalendars,
		Lookback:         cfg.Lookback,
		Lookahead:        cfg.Lookahead,
	})
	if err != nil {
		return err
	}
	defer reader.Close()

	sink, closeSink := buildSink(cfg, logger)
	defer closeSink()
	logger.Debug("emit mode", "mode", cfg.EmitMode, "webhook", cfg.WebhookURL != "", "amqp", cfg.AMQPURL != "", "pubsub", cfg.PubSubProject != "", "kafka", len(cfg.KafkaBrokers) > 0)

	var triggers <-chan struct{}
	if cfg.Watch && !once {
		w, err := watch.New(cfg.DatabasePath, cfg.WatchDebounce, logger)
		if err != nil {
			logger.Warn("file watcher unavailable, falling back to polling", "error", err)
		} else {
			defer w.Close()
			triggers = w.Events()
			logger.Debug("file watcher enabled", "path", cfg.DatabasePath, "debounce", cfg.WatchDebounce)
		}
	}

	p, err := poller.New(poller.Options{
		Reader:          reader,
		Sink:            sink,
		Logger:          logger,
		StatePath:       cfg.StatePath,
		Interval:        cfg.PollInterval,
		IncludeRemoved:  cfg.IncludeRemoved,
		EmitOnFirstPoll: cfg.EmitOnFirstPoll,
		Triggers:        triggers,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if once {
		return p.PollOnce(ctx)
	}
	return p.Run(ctx)
}

func buildSink(cfg *config.Config, logger *slog.Logger) (emit.Sink, func()) {
	var (
		amqpEmitter   *emit.AMQP
		pubsubEmitter *emit.PubSub
		kafkaEmitter  *emit.Kafka
		closers       []func()
	)

	if cfg.AMQPURL != "" {
		amqpEmitter = emit.NewAMQP(emit.AMQPOptions{
			URL:          cfg.AMQPURL,
			Exchange:     cfg.AMQPExchange,
			RoutingKey:   cfg.AMQPRoutingKey,
			Queue:        cfg.AMQPQueue,
			DeclareQueue: cfg.AMQPDeclareQueue,
			Durable:      cfg.AMQPQueueDurable,
			Persistent:   cfg.AMQPPersistent,
			Logger:       logger,
		})
		closers = append(closers, func() { _ = amqpEmitter.Close() })
		logger.Debug("amqp bridge enabled", "url", cfg.AMQPURL, "queue", cfg.AMQPQueue, "exchange", cfg.AMQPExchange)
	}
	if cfg.PubSubProject != "" {
		pubsubEmitter = emit.NewPubSub(emit.PubSubOptions{
			Project:         cfg.PubSubProject,
			Topic:           cfg.PubSubTopic,
			OrderingKey:     cfg.PubSubOrderingKey,
			CredentialsFile: cfg.PubSubCredentials,
			Logger:          logger,
		})
		closers = append(closers, func() { _ = pubsubEmitter.Close() })
		logger.Debug("pubsub bridge enabled", "project", cfg.PubSubProject, "topic", cfg.PubSubTopic)
	}
	if len(cfg.KafkaBrokers) > 0 {
		kafkaEmitter = emit.NewKafka(emit.KafkaOptions{
			Brokers:  cfg.KafkaBrokers,
			Topic:    cfg.KafkaTopic,
			ClientID: cfg.KafkaClientID,
			Username: cfg.KafkaUsername,
			Password: cfg.KafkaPassword,
			TLS:      cfg.KafkaTLS,
			Logger:   logger,
		})
		closers = append(closers, func() { _ = kafkaEmitter.Close() })
		logger.Debug("kafka bridge enabled", "brokers", cfg.KafkaBrokers, "topic", cfg.KafkaTopic)
	}

	closeSink := func() {
		for _, close := range closers {
			close()
		}
	}

	if cfg.EmitMode == emit.ModeStats {
		var emitters []emit.StatsEmitter
		if cfg.EmitStdout {
			emitters = append(emitters, emit.NewStatsStdout(os.Stdout))
		}
		if cfg.WebhookURL != "" {
			emitters = append(emitters, emit.NewStatsWebhook(cfg.WebhookURL, cfg.WebhookTimeout, cfg.WebhookHeaders))
			logger.Debug("stats webhook enabled", "url", cfg.WebhookURL)
		}
		if amqpEmitter != nil {
			emitters = append(emitters, amqpEmitter)
		}
		if pubsubEmitter != nil {
			emitters = append(emitters, pubsubEmitter)
		}
		if kafkaEmitter != nil {
			emitters = append(emitters, kafkaEmitter)
		}
		return emit.StatsSink{Emitters: emitters}, closeSink
	}

	var emitters []emit.Emitter
	if cfg.EmitStdout {
		emitters = append(emitters, emit.NewStdout(os.Stdout))
	}
	if cfg.WebhookURL != "" {
		emitters = append(emitters, emit.NewWebhook(cfg.WebhookURL, cfg.WebhookTimeout, cfg.WebhookHeaders))
		logger.Debug("webhook enabled", "url", cfg.WebhookURL)
	}
	if amqpEmitter != nil {
		emitters = append(emitters, amqpEmitter)
	}
	if pubsubEmitter != nil {
		emitters = append(emitters, pubsubEmitter)
	}
	if kafkaEmitter != nil {
		emitters = append(emitters, kafkaEmitter)
	}
	return emit.Multi{Emitters: emitters}, closeSink
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	handler := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl})
	return slog.New(handler)
}
