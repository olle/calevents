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
	"calevents/internal/report"
	"calevents/internal/state"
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
		sweep       bool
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
  emit_mode: [changes, stats]               # any of: changes, stats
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
  watch: true                               # poll immediately on Calendar DB changes
  sweep: false                              # periodic full sweep of older events`)
	}
	flag.StringVar(&configPath, "config", "", "path to YAML config (default: ./"+config.DefaultConfigFile+" if present)")
	flag.BoolVar(&once, "once", false, "run a single poll and exit (a full sweep when sweep is enabled)")
	flag.BoolVar(&sweep, "sweep", false, "enable periodic full sweeps (overrides the config value)")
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
	if flagSet("sweep") {
		cfg.Sweep = sweep
	}
	if statsOnly {
		cfg.EmitModes = []string{report.ModeStats}
	}

	logger := newLogger(cfg.LogLevel)
	logger.Debug("configuration loaded",
		"database", cfg.DatabasePath,
		"state", cfg.StatePath,
		"interval", cfg.PollInterval,
	)

	source, err := sqlitedb.NewSource(sqlitedb.SourceOptions{
		Reader: sqlitedb.Options{
			Path:             cfg.DatabasePath,
			IncludeCalendars: cfg.IncludeCalendars,
			ExcludeCalendars: cfg.ExcludeCalendars,
			Lookback:         cfg.Lookback,
			Lookahead:        cfg.Lookahead,
		},
		Watch:         cfg.Watch && !once,
		WatchDebounce: cfg.WatchDebounce,
		Logger:        logger,
	})
	if err != nil {
		return err
	}
	defer source.Close()

	sink, closeSink := buildSink(cfg, logger)
	defer closeSink()
	logger.Debug("emit modes", "modes", cfg.EmitModes, "webhook", cfg.WebhookURL != "", "amqp", cfg.AMQPURL != "", "pubsub", cfg.PubSubProject != "", "kafka", len(cfg.KafkaBrokers) > 0)

	p, err := poller.New(poller.Options{
		Reader:          source,
		Sink:            sink,
		Store:           state.FileStore{Path: cfg.StatePath},
		Logger:          logger,
		Interval:        cfg.PollInterval,
		IncludeRemoved:  cfg.IncludeRemoved,
		EmitOnFirstPoll: cfg.EmitOnFirstPoll,
		Triggers:        source.Changes(),
		Sweep:           cfg.Sweep,
		Lookback:        cfg.Lookback,
		Lookahead:       cfg.Lookahead,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if once {
		if cfg.Sweep {
			return p.SweepOnce(ctx)
		}
		return p.PollOnce(ctx)
	}
	return p.Run(ctx)
}

func buildSink(cfg *config.Config, logger *slog.Logger) (poller.Sink, func()) {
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

	sinks := make([]emit.Publisher, 0, len(cfg.EmitModes))
	for _, mode := range cfg.EmitModes {
		switch mode {
		case report.ModeChanges:
			sinks = append(sinks, buildChangesSink(cfg, logger, amqpEmitter, pubsubEmitter, kafkaEmitter))
		case report.ModeStats:
			sinks = append(sinks, buildStatsSink(cfg, logger, amqpEmitter, pubsubEmitter, kafkaEmitter))
		}
	}
	return emit.Multi{Sinks: sinks}, closeSink
}

// buildChangesSink fans detailed changes out to every configured transport.
func buildChangesSink(cfg *config.Config, logger *slog.Logger, amqp *emit.AMQP, pubsub *emit.PubSub, kafka *emit.Kafka) emit.Publisher {
	var sinks []emit.Publisher
	if cfg.EmitStdout {
		sinks = append(sinks, emit.NewStdout(os.Stdout))
	}
	if cfg.WebhookURL != "" {
		sinks = append(sinks, emit.NewWebhook(cfg.WebhookURL, cfg.WebhookTimeout, cfg.WebhookHeaders))
		logger.Debug("changes webhook enabled", "url", cfg.WebhookURL)
	}
	if amqp != nil {
		sinks = append(sinks, amqp)
	}
	if pubsub != nil {
		sinks = append(sinks, pubsub)
	}
	if kafka != nil {
		sinks = append(sinks, kafka)
	}
	return emit.Multi{Sinks: sinks}
}

// buildStatsSink aggregates changes into a summary per poll and fans it out.
func buildStatsSink(cfg *config.Config, logger *slog.Logger, amqp *emit.AMQP, pubsub *emit.PubSub, kafka *emit.Kafka) emit.Publisher {
	var sinks []emit.SummaryPublisher
	if cfg.EmitStdout {
		sinks = append(sinks, emit.NewStatsStdout(os.Stdout))
	}
	if cfg.WebhookURL != "" {
		sinks = append(sinks, emit.NewStatsWebhook(cfg.WebhookURL, cfg.WebhookTimeout, cfg.WebhookHeaders))
		logger.Debug("stats webhook enabled", "url", cfg.WebhookURL)
	}
	if amqp != nil {
		sinks = append(sinks, amqp)
	}
	if pubsub != nil {
		sinks = append(sinks, pubsub)
	}
	if kafka != nil {
		sinks = append(sinks, kafka)
	}
	return emit.StatsSink{Sinks: sinks}
}

// flagSet reports whether name was explicitly provided on the command line.
// It lets flags override config values without clobbering defaults.
func flagSet(name string) bool {
	set := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == name {
			set = true
		}
	})
	return set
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
