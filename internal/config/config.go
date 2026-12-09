package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// DefaultConfigFile is the file consulted when no explicit -config is given.
const DefaultConfigFile = "calendar-poll.yaml"

// Config is the fully resolved runtime configuration.
type Config struct {
	PollInterval     time.Duration
	DatabasePath     string
	StatePath        string
	Lookback         time.Duration
	Lookahead        time.Duration
	IncludeCalendars []string
	ExcludeCalendars []string
	EmitMode         string
	EmitStdout       bool
	EmitOnFirstPoll  bool
	IncludeRemoved   bool
	Watch            bool
	WatchDebounce    time.Duration
	WebhookURL       string
	WebhookTimeout   time.Duration
	WebhookHeaders   map[string]string
	LogLevel         string
}

// Duration unmarshals strings such as "60s" or "5m" from YAML.
type Duration time.Duration

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var s string
	if err := value.Decode(&s); err != nil {
		return err
	}
	if strings.TrimSpace(s) == "" {
		*d = 0
		return nil
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	*d = Duration(parsed)
	return nil
}

// fileConfig mirrors the YAML file. Pointer fields distinguish "unset" from an
// explicit zero value so defaults can be applied.
type fileConfig struct {
	PollInterval     *Duration         `yaml:"poll_interval"`
	DatabasePath     *string           `yaml:"database_path"`
	StatePath        *string           `yaml:"state_path"`
	Lookback         *Duration         `yaml:"lookback"`
	Lookahead        *Duration         `yaml:"lookahead"`
	IncludeCalendars []string          `yaml:"include_calendars"`
	ExcludeCalendars []string          `yaml:"exclude_calendars"`
	EmitMode         *string           `yaml:"emit_mode"`
	EmitStdout       *bool             `yaml:"emit_stdout"`
	EmitOnFirstPoll  *bool             `yaml:"emit_on_first_poll"`
	IncludeRemoved   *bool             `yaml:"include_removed"`
	Watch            *bool             `yaml:"watch"`
	WatchDebounce    *Duration         `yaml:"watch_debounce"`
	WebhookURL       *string           `yaml:"webhook_url"`
	WebhookTimeout   *Duration         `yaml:"webhook_timeout"`
	WebhookHeaders   map[string]string `yaml:"webhook_headers"`
	LogLevel         *string           `yaml:"log_level"`
}

// Load reads configuration from path. An empty path means "use
// DefaultConfigFile if it exists, otherwise built-in defaults". An explicit
// path must exist.
func Load(path string) (*Config, error) {
	cfg := defaults()

	explicit := path != ""
	if !explicit {
		path = DefaultConfigFile
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && !explicit {
			return finalize(cfg)
		}
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}

	var fc fileConfig
	if err := yaml.Unmarshal(data, &fc); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", path, err)
	}
	apply(cfg, &fc)

	return finalize(cfg)
}

func defaults() *Config {
	return &Config{
		PollInterval:   30 * time.Second,
		DatabasePath:   detectDatabase(),
		StatePath:      defaultStatePath(),
		EmitMode:       "changes",
		EmitStdout:     true,
		IncludeRemoved: true,
		Watch:          true,
		WatchDebounce:  250 * time.Millisecond,
		WebhookTimeout: 10 * time.Second,
		LogLevel:       "info",
	}
}

func apply(cfg *Config, fc *fileConfig) {
	if fc.PollInterval != nil {
		cfg.PollInterval = time.Duration(*fc.PollInterval)
	}
	if fc.DatabasePath != nil {
		cfg.DatabasePath = *fc.DatabasePath
	}
	if fc.StatePath != nil {
		cfg.StatePath = *fc.StatePath
	}
	if fc.Lookback != nil {
		cfg.Lookback = time.Duration(*fc.Lookback)
	}
	if fc.Lookahead != nil {
		cfg.Lookahead = time.Duration(*fc.Lookahead)
	}
	cfg.IncludeCalendars = fc.IncludeCalendars
	cfg.ExcludeCalendars = fc.ExcludeCalendars
	if fc.EmitMode != nil {
		cfg.EmitMode = *fc.EmitMode
	}
	if fc.EmitStdout != nil {
		cfg.EmitStdout = *fc.EmitStdout
	}
	if fc.EmitOnFirstPoll != nil {
		cfg.EmitOnFirstPoll = *fc.EmitOnFirstPoll
	}
	if fc.IncludeRemoved != nil {
		cfg.IncludeRemoved = *fc.IncludeRemoved
	}
	if fc.Watch != nil {
		cfg.Watch = *fc.Watch
	}
	if fc.WatchDebounce != nil {
		cfg.WatchDebounce = time.Duration(*fc.WatchDebounce)
	}
	if fc.WebhookURL != nil {
		cfg.WebhookURL = *fc.WebhookURL
	}
	if fc.WebhookTimeout != nil {
		cfg.WebhookTimeout = time.Duration(*fc.WebhookTimeout)
	}
	cfg.WebhookHeaders = fc.WebhookHeaders
	if fc.LogLevel != nil {
		cfg.LogLevel = *fc.LogLevel
	}
}

func finalize(cfg *Config) (*Config, error) {
	if cfg.PollInterval <= 0 {
		return nil, fmt.Errorf("poll_interval must be > 0, got %s", cfg.PollInterval)
	}
	if cfg.Lookback < 0 {
		return nil, fmt.Errorf("lookback must be >= 0, got %s", cfg.Lookback)
	}
	if cfg.Lookahead < 0 {
		return nil, fmt.Errorf("lookahead must be >= 0, got %s", cfg.Lookahead)
	}
	if cfg.WatchDebounce < 0 {
		return nil, fmt.Errorf("watch_debounce must be >= 0, got %s", cfg.WatchDebounce)
	}
	if cfg.WebhookTimeout <= 0 {
		return nil, fmt.Errorf("webhook_timeout must be > 0, got %s", cfg.WebhookTimeout)
	}
	if cfg.WebhookURL != "" {
		u, err := url.Parse(cfg.WebhookURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("webhook_url must be a valid http(s) URL, got %q", cfg.WebhookURL)
		}
	}

	cfg.EmitMode = strings.ToLower(strings.TrimSpace(cfg.EmitMode))
	if cfg.EmitMode != "changes" && cfg.EmitMode != "stats" {
		return nil, fmt.Errorf("emit_mode must be one of changes, stats; got %q", cfg.EmitMode)
	}

	var err error
	if cfg.DatabasePath, err = expandHome(cfg.DatabasePath); err != nil {
		return nil, err
	}
	if cfg.StatePath, err = expandHome(cfg.StatePath); err != nil {
		return nil, err
	}
	if cfg.StatePath == "" {
		return nil, errors.New("state_path must not be empty")
	}
	if !validLogLevel(cfg.LogLevel) {
		return nil, fmt.Errorf("log_level must be one of debug, info, warn, error; got %q", cfg.LogLevel)
	}

	return cfg, nil
}

func validLogLevel(s string) bool {
	switch strings.ToLower(s) {
	case "debug", "info", "warn", "warning", "error":
		return true
	}
	return false
}

func expandHome(path string) (string, error) {
	if path == "" || !strings.HasPrefix(path, "~") {
		return path, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	if path == "~" {
		return home, nil
	}
	if strings.HasPrefix(path, "~/") {
		return filepath.Join(home, path[2:]), nil
	}
	return path, nil
}

func defaultStatePath() string {
	dir, err := os.UserConfigDir()
	if err != nil {
		dir = "."
	}
	return filepath.Join(dir, "calendarpoll", "state.json")
}

// detectDatabase returns the macOS Calendar SQLite database, preferring the
// modern group-container location and falling back to the legacy path.
func detectDatabase() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	candidates := []string{
		filepath.Join(home, "Library", "Group Containers", "group.com.apple.calendar", "Calendar.sqlitedb"),
		filepath.Join(home, "Library", "Calendars", "Calendar.sqlitedb"),
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c
		}
	}
	return candidates[0]
}
