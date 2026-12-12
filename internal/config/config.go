package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// DefaultConfigFile is the file consulted when no explicit -config is given.
const DefaultConfigFile = "calevents.yaml"

// Config is the fully resolved runtime configuration.
type Config struct {
	PollInterval      time.Duration
	DatabasePath      string
	StatePath         string
	Lookback          time.Duration
	Lookahead         time.Duration
	IncludeCalendars  []string
	ExcludeCalendars  []string
	EmitModes         []string
	EmitStdout        bool
	EmitOnFirstPoll   bool
	IncludeRemoved    bool
	Watch             bool
	WatchDebounce     time.Duration
	Sweep             bool
	WebhookURL        string
	WebhookTimeout    time.Duration
	WebhookHeaders    map[string]string
	AMQPURL           string
	AMQPExchange      string
	AMQPRoutingKey    string
	AMQPQueue         string
	AMQPDeclareQueue  bool
	AMQPQueueDurable  bool
	AMQPPersistent    bool
	PubSubProject     string
	PubSubTopic       string
	PubSubOrderingKey string
	PubSubCredentials string
	KafkaBrokers      []string
	KafkaTopic        string
	KafkaClientID     string
	KafkaUsername     string
	KafkaPassword     string
	KafkaTLS          bool
	LogLevel          string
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

// emitModes accepts either a single mode string or a list of modes in YAML.
type emitModes []string

func (m *emitModes) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		var s string
		if err := value.Decode(&s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			*m = nil
			return nil
		}
		*m = emitModes{s}
		return nil
	case yaml.SequenceNode:
		var list []string
		if err := value.Decode(&list); err != nil {
			return err
		}
		*m = list
		return nil
	default:
		return fmt.Errorf("emit_mode must be a string or a list of strings")
	}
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
	EmitMode         *emitModes        `yaml:"emit_mode"`
	EmitModes        *emitModes        `yaml:"emit_modes"`
	EmitStdout       *bool             `yaml:"emit_stdout"`
	EmitOnFirstPoll  *bool             `yaml:"emit_on_first_poll"`
	IncludeRemoved   *bool             `yaml:"include_removed"`
	Watch            *bool             `yaml:"watch"`
	WatchDebounce    *Duration         `yaml:"watch_debounce"`
	Sweep            *bool             `yaml:"sweep"`
	WebhookURL       *string           `yaml:"webhook_url"`
	WebhookTimeout   *Duration         `yaml:"webhook_timeout"`
	WebhookHeaders   map[string]string `yaml:"webhook_headers"`
	AMQPURL          *string           `yaml:"amqp_url"`
	AMQPExchange     *string           `yaml:"amqp_exchange"`
	AMQPRoutingKey   *string           `yaml:"amqp_routing_key"`
	AMQPQueue        *string           `yaml:"amqp_queue"`
	AMQPDeclareQueue *bool             `yaml:"amqp_declare_queue"`
	AMQPQueueDurable *bool             `yaml:"amqp_queue_durable"`
	AMQPPersistent   *bool             `yaml:"amqp_persistent"`
	PubSubProject    *string           `yaml:"pubsub_project"`
	PubSubTopic      *string           `yaml:"pubsub_topic"`
	PubSubOrdering   *string           `yaml:"pubsub_ordering_key"`
	PubSubCredsFile  *string           `yaml:"pubsub_credentials_file"`
	KafkaBrokers     []string          `yaml:"kafka_brokers"`
	KafkaTopic       *string           `yaml:"kafka_topic"`
	KafkaClientID    *string           `yaml:"kafka_client_id"`
	KafkaUsername    *string           `yaml:"kafka_username"`
	KafkaPassword    *string           `yaml:"kafka_password"`
	KafkaTLS         *bool             `yaml:"kafka_tls"`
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
		PollInterval:     30 * time.Second,
		DatabasePath:     detectDatabase(),
		StatePath:        defaultStatePath(),
		EmitModes:        []string{"changes"},
		EmitStdout:       true,
		IncludeRemoved:   true,
		Watch:            true,
		WatchDebounce:    250 * time.Millisecond,
		WebhookTimeout:   10 * time.Second,
		AMQPQueue:        "calevents",
		AMQPDeclareQueue: true,
		AMQPQueueDurable: true,
		AMQPPersistent:   true,
		PubSubTopic:      "calevents",
		KafkaTopic:       "calevents",
		KafkaClientID:    "calevents",
		LogLevel:         "info",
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
	switch {
	case fc.EmitModes != nil:
		cfg.EmitModes = append([]string(nil), (*fc.EmitModes)...)
	case fc.EmitMode != nil:
		cfg.EmitModes = append([]string(nil), (*fc.EmitMode)...)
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
	if fc.Sweep != nil {
		cfg.Sweep = *fc.Sweep
	}
	if fc.WebhookURL != nil {
		cfg.WebhookURL = *fc.WebhookURL
	}
	if fc.WebhookTimeout != nil {
		cfg.WebhookTimeout = time.Duration(*fc.WebhookTimeout)
	}
	cfg.WebhookHeaders = fc.WebhookHeaders
	if fc.AMQPURL != nil {
		cfg.AMQPURL = *fc.AMQPURL
	}
	if fc.AMQPExchange != nil {
		cfg.AMQPExchange = *fc.AMQPExchange
	}
	if fc.AMQPRoutingKey != nil {
		cfg.AMQPRoutingKey = *fc.AMQPRoutingKey
	}
	if fc.AMQPQueue != nil {
		cfg.AMQPQueue = *fc.AMQPQueue
	}
	if fc.AMQPDeclareQueue != nil {
		cfg.AMQPDeclareQueue = *fc.AMQPDeclareQueue
	}
	if fc.AMQPQueueDurable != nil {
		cfg.AMQPQueueDurable = *fc.AMQPQueueDurable
	}
	if fc.AMQPPersistent != nil {
		cfg.AMQPPersistent = *fc.AMQPPersistent
	}
	if fc.PubSubProject != nil {
		cfg.PubSubProject = *fc.PubSubProject
	}
	if fc.PubSubTopic != nil {
		cfg.PubSubTopic = *fc.PubSubTopic
	}
	if fc.PubSubOrdering != nil {
		cfg.PubSubOrderingKey = *fc.PubSubOrdering
	}
	if fc.PubSubCredsFile != nil {
		cfg.PubSubCredentials = *fc.PubSubCredsFile
	}
	cfg.KafkaBrokers = fc.KafkaBrokers
	if fc.KafkaTopic != nil {
		cfg.KafkaTopic = *fc.KafkaTopic
	}
	if fc.KafkaClientID != nil {
		cfg.KafkaClientID = *fc.KafkaClientID
	}
	if fc.KafkaUsername != nil {
		cfg.KafkaUsername = *fc.KafkaUsername
	}
	if fc.KafkaPassword != nil {
		cfg.KafkaPassword = *fc.KafkaPassword
	}
	if fc.KafkaTLS != nil {
		cfg.KafkaTLS = *fc.KafkaTLS
	}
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
	if cfg.AMQPURL != "" {
		u, err := url.Parse(cfg.AMQPURL)
		if err != nil || (u.Scheme != "amqp" && u.Scheme != "amqps") || u.Host == "" {
			return nil, fmt.Errorf("amqp_url must be a valid amqp(s) URL, got %q", cfg.AMQPURL)
		}
		cfg.AMQPQueue = strings.TrimSpace(cfg.AMQPQueue)
		if cfg.AMQPQueue == "" {
			return nil, errors.New("amqp_queue must not be empty when amqp_url is set")
		}
		cfg.AMQPExchange = strings.TrimSpace(cfg.AMQPExchange)
		cfg.AMQPRoutingKey = strings.TrimSpace(cfg.AMQPRoutingKey)
		if cfg.AMQPExchange == "" && cfg.AMQPRoutingKey != "" && cfg.AMQPRoutingKey != cfg.AMQPQueue {
			return nil, fmt.Errorf(
				"amqp_routing_key only applies to a custom amqp_exchange; the default exchange routes by amqp_queue (%q)",
				cfg.AMQPQueue,
			)
		}
	}
	cfg.PubSubProject = strings.TrimSpace(cfg.PubSubProject)
	if cfg.PubSubProject != "" {
		cfg.PubSubTopic = strings.TrimSpace(cfg.PubSubTopic)
		if cfg.PubSubTopic == "" {
			return nil, errors.New("pubsub_topic must not be empty when pubsub_project is set")
		}
		cfg.PubSubOrderingKey = strings.TrimSpace(cfg.PubSubOrderingKey)
		if cfg.PubSubCredentials != "" {
			path, err := expandHome(cfg.PubSubCredentials)
			if err != nil {
				return nil, err
			}
			if _, err := os.Stat(path); err != nil {
				return nil, fmt.Errorf("pubsub_credentials_file %q: %w", path, err)
			}
			cfg.PubSubCredentials = path
		}
	}

	brokers := make([]string, 0, len(cfg.KafkaBrokers))
	for _, b := range cfg.KafkaBrokers {
		if b = strings.TrimSpace(b); b == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(b); err != nil {
			return nil, fmt.Errorf("kafka_brokers entry %q must be host:port: %w", b, err)
		}
		brokers = append(brokers, b)
	}
	cfg.KafkaBrokers = brokers
	if len(cfg.KafkaBrokers) > 0 {
		cfg.KafkaTopic = strings.TrimSpace(cfg.KafkaTopic)
		if cfg.KafkaTopic == "" {
			return nil, errors.New("kafka_topic must not be empty when kafka_brokers is set")
		}
		cfg.KafkaClientID = strings.TrimSpace(cfg.KafkaClientID)
		cfg.KafkaUsername = strings.TrimSpace(cfg.KafkaUsername)
	}

	modes, err := normalizeEmitModes(cfg.EmitModes)
	if err != nil {
		return nil, err
	}
	cfg.EmitModes = modes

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

func normalizeEmitModes(modes []string) ([]string, error) {
	seen := make(map[string]bool, len(modes))
	normalized := make([]string, 0, len(modes))
	for _, mode := range modes {
		mode = strings.ToLower(strings.TrimSpace(mode))
		if mode == "" {
			continue
		}
		if mode != "changes" && mode != "stats" {
			return nil, fmt.Errorf("emit_mode must be one of changes, stats; got %q", mode)
		}
		if seen[mode] {
			continue
		}
		seen[mode] = true
		normalized = append(normalized, mode)
	}
	if len(normalized) == 0 {
		return nil, errors.New("emit_mode must include at least one of: changes, stats")
	}
	return normalized, nil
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
	return filepath.Join(dir, "calevents", "state.json")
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
