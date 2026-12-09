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

	"calendarpoll/internal/calendar/sqlitedb"
	"calendarpoll/internal/config"
	"calendarpoll/internal/emit"
	"calendarpoll/internal/poller"
	"calendarpoll/internal/watch"
)

// version is overridable at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "calendarpoll:", err)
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
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: %s [flags]\n\nFlags:\n", os.Args[0])
		flag.PrintDefaults()
		fmt.Fprintln(flag.CommandLine.Output(), `
Example config (calendar-poll.yaml):
  poll_interval: 30s
  include_calendars: ["Work", "Personal"]
  exclude_calendars: ["Birthdays"]
  lookback: 168h        # ignore events starting >7d ago
  lookahead: 720h       # ignore events starting >30d ahead
  emit_mode: changes    # changes | stats
  emit_on_first_poll: true
  watch: true
  webhook_url: https://example.com/hook`)
	}
	flag.StringVar(&configPath, "config", "", "path to YAML config (default: ./"+config.DefaultConfigFile+" if present)")
	flag.BoolVar(&once, "once", false, "run a single poll and exit")
	flag.BoolVar(&statsOnly, "stats", false, "only notify the statistics of changes (counts per calendar), not individual events")
	flag.BoolVar(&showVersion, "version", false, "print version and exit")
	flag.Parse()

	if showVersion {
		fmt.Println("calendarpoll", version)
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

	sink := buildSink(cfg, logger)
	logger.Debug("emit mode", "mode", cfg.EmitMode, "webhook", cfg.WebhookURL != "")

	var triggers <-chan struct{}
	if cfg.Watch && !once {
		w, err := watch.New(cfg.DatabasePath, cfg.WatchDebounce, logger)
		if err != nil {
			return fmt.Errorf("start file watcher: %w", err)
		}
		defer w.Close()
		triggers = w.Events()
		logger.Debug("file watcher enabled", "path", cfg.DatabasePath, "debounce", cfg.WatchDebounce)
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

func buildSink(cfg *config.Config, logger *slog.Logger) emit.Sink {
	if cfg.EmitMode == emit.ModeStats {
		var emitters []emit.StatsEmitter
		if cfg.EmitStdout {
			emitters = append(emitters, emit.NewStatsStdout(os.Stdout))
		}
		if cfg.WebhookURL != "" {
			emitters = append(emitters, emit.NewStatsWebhook(cfg.WebhookURL, cfg.WebhookTimeout, cfg.WebhookHeaders))
			logger.Debug("stats webhook enabled", "url", cfg.WebhookURL)
		}
		return emit.StatsSink{Emitters: emitters}
	}

	var emitters []emit.Emitter
	if cfg.EmitStdout {
		emitters = append(emitters, emit.NewStdout(os.Stdout))
	}
	if cfg.WebhookURL != "" {
		emitters = append(emitters, emit.NewWebhook(cfg.WebhookURL, cfg.WebhookTimeout, cfg.WebhookHeaders))
		logger.Debug("webhook enabled", "url", cfg.WebhookURL)
	}
	return emit.Multi{Emitters: emitters}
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
