package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDefaultsWithoutFile(t *testing.T) {
	t.Chdir(t.TempDir())

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.PollInterval != 30*time.Second {
		t.Errorf("PollInterval = %s, want 30s", cfg.PollInterval)
	}
	if !cfg.EmitStdout || !cfg.IncludeRemoved || cfg.EmitOnFirstPoll {
		t.Errorf("unexpected boolean defaults: %+v", cfg)
	}
	if !cfg.Watch {
		t.Errorf("Watch = false, want true")
	}
	if cfg.Sweep {
		t.Errorf("Sweep = true, want false by default")
	}
	if cfg.WatchDebounce != 250*time.Millisecond {
		t.Errorf("WatchDebounce = %s, want 250ms", cfg.WatchDebounce)
	}
	if cfg.WebhookTimeout != 10*time.Second {
		t.Errorf("WebhookTimeout = %s, want 10s", cfg.WebhookTimeout)
	}
	if len(cfg.EmitModes) != 1 || cfg.EmitModes[0] != "changes" {
		t.Errorf("EmitModes = %v, want [changes]", cfg.EmitModes)
	}
	if cfg.LogLevel != "info" {
		t.Errorf("LogLevel = %q, want info", cfg.LogLevel)
	}
	if cfg.DatabasePath == "" || cfg.StatePath == "" {
		t.Errorf("expected non-empty default paths")
	}
}

func TestLoadExplicitFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, `
poll_interval: 5m
database_path: /tmp/db
state_path: /tmp/state.json
lookback: 720h
lookahead: 2160h
include_calendars: ["Work"]
exclude_calendars: ["Birthdays"]
emit_stdout: false
emit_on_first_poll: true
include_removed: false
watch: false
sweep: true
webhook_url: https://example.com/hook
webhook_timeout: 3s
webhook_headers:
  Authorization: Bearer token
log_level: debug
`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.PollInterval != 5*time.Minute {
		t.Errorf("PollInterval = %s", cfg.PollInterval)
	}
	if cfg.DatabasePath != "/tmp/db" || cfg.StatePath != "/tmp/state.json" {
		t.Errorf("paths = %q / %q", cfg.DatabasePath, cfg.StatePath)
	}
	if cfg.Lookback != 720*time.Hour || cfg.Lookahead != 2160*time.Hour {
		t.Errorf("windows = %s / %s", cfg.Lookback, cfg.Lookahead)
	}
	if len(cfg.IncludeCalendars) != 1 || cfg.IncludeCalendars[0] != "Work" {
		t.Errorf("include = %v", cfg.IncludeCalendars)
	}
	if cfg.EmitStdout || !cfg.EmitOnFirstPoll || cfg.IncludeRemoved {
		t.Errorf("unexpected booleans: %+v", cfg)
	}
	if !cfg.Sweep {
		t.Errorf("Sweep = false, want true")
	}
	if cfg.WebhookURL != "https://example.com/hook" || cfg.WebhookTimeout != 3*time.Second {
		t.Errorf("webhook = %q / %s", cfg.WebhookURL, cfg.WebhookTimeout)
	}
	if cfg.WebhookHeaders["Authorization"] != "Bearer token" {
		t.Errorf("headers = %v", cfg.WebhookHeaders)
	}
}

func TestTildeExpansion(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip("no home dir")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "state_path: ~/calevents/state.json\n")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if want := filepath.Join(home, "calevents", "state.json"); cfg.StatePath != want {
		t.Errorf("StatePath = %q, want %q", cfg.StatePath, want)
	}
}

func TestEmitModeStats(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "emit_mode: Stats\n")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.EmitModes) != 1 || cfg.EmitModes[0] != "stats" {
		t.Errorf("EmitModes = %v, want [stats]", cfg.EmitModes)
	}
}

func TestEmitModesList(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "emit_modes: [changes, stats]\n")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.EmitModes) != 2 || cfg.EmitModes[0] != "changes" || cfg.EmitModes[1] != "stats" {
		t.Errorf("EmitModes = %v, want [changes stats]", cfg.EmitModes)
	}
}

func TestEmitModeListLegacyKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "emit_mode: [Stats, CHANGES]\n")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.EmitModes) != 2 || cfg.EmitModes[0] != "stats" || cfg.EmitModes[1] != "changes" {
		t.Errorf("EmitModes = %v, want [stats changes]", cfg.EmitModes)
	}
}

func TestEmitModesDeduplicates(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "emit_modes: [stats, stats, changes]\n")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.EmitModes) != 2 || cfg.EmitModes[0] != "stats" || cfg.EmitModes[1] != "changes" {
		t.Errorf("EmitModes = %v, want [stats changes]", cfg.EmitModes)
	}
}

func TestEmitModesEmpty(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "emit_modes: []\n")

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for empty emit_modes")
	}
}

func TestInvalidEmitMode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "emit_mode: verbose\n")

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for invalid emit_mode")
	}
}

func TestInvalidDuration(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "poll_interval: soon\n")

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for invalid duration")
	}
}

func TestAMQPConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, `
amqp_url: amqp://guest:guest@localhost:5672/
amqp_exchange: calendar
amqp_routing_key: calendar.events
amqp_queue: my-events
amqp_declare_queue: false
amqp_queue_durable: false
amqp_persistent: false
`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AMQPURL != "amqp://guest:guest@localhost:5672/" {
		t.Errorf("AMQPURL = %q", cfg.AMQPURL)
	}
	if cfg.AMQPExchange != "calendar" {
		t.Errorf("AMQPExchange = %q", cfg.AMQPExchange)
	}
	if cfg.AMQPRoutingKey != "calendar.events" {
		t.Errorf("AMQPRoutingKey = %q", cfg.AMQPRoutingKey)
	}
	if cfg.AMQPQueue != "my-events" {
		t.Errorf("AMQPQueue = %q", cfg.AMQPQueue)
	}
	if cfg.AMQPDeclareQueue || cfg.AMQPQueueDurable || cfg.AMQPPersistent {
		t.Errorf("unexpected AMQP booleans: %+v", cfg)
	}
}

func TestAMQPDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "amqp_url: amqps://user:pass@broker.example:5671/\n")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.AMQPQueue != "calevents" {
		t.Errorf("AMQPQueue = %q, want calevents", cfg.AMQPQueue)
	}
	if cfg.AMQPExchange != "" || cfg.AMQPRoutingKey != "" {
		t.Errorf("expected default exchange with empty routing key, got %q / %q", cfg.AMQPExchange, cfg.AMQPRoutingKey)
	}
	if !cfg.AMQPDeclareQueue || !cfg.AMQPQueueDurable || !cfg.AMQPPersistent {
		t.Errorf("AMQP options should default to true: %+v", cfg)
	}
}

func TestAMQPRoutingKeyWithDefaultExchange(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, `
amqp_url: amqp://guest:guest@localhost:5672/
amqp_routing_key: something-else
`)

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for routing key with default exchange")
	}
}

func TestInvalidAMQPURL(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "amqp_url: http://localhost:15672/\n")

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for non-amqp url")
	}
}

func TestAMQPEmptyQueue(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, `
amqp_url: amqp://guest:guest@localhost:5672/
amqp_queue: ""
`)

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for empty amqp_queue")
	}
}

func TestPubSubConfig(t *testing.T) {
	dir := t.TempDir()
	creds := filepath.Join(dir, "creds.json")
	if err := os.WriteFile(creds, []byte("{}"), 0o600); err != nil {
		t.Fatalf("write creds: %v", err)
	}
	path := filepath.Join(dir, "config.yaml")
	write(t, path, `
pubsub_project: my-project
pubsub_topic: my-topic
pubsub_ordering_key: calendar
pubsub_credentials_file: `+creds+`
`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.PubSubProject != "my-project" || cfg.PubSubTopic != "my-topic" {
		t.Errorf("project/topic = %q / %q", cfg.PubSubProject, cfg.PubSubTopic)
	}
	if cfg.PubSubOrderingKey != "calendar" {
		t.Errorf("PubSubOrderingKey = %q", cfg.PubSubOrderingKey)
	}
	if cfg.PubSubCredentials != creds {
		t.Errorf("PubSubCredentials = %q, want %q", cfg.PubSubCredentials, creds)
	}
}

func TestPubSubDefaultsAndDisabled(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "pubsub_project: my-project\n")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.PubSubTopic != "calevents" {
		t.Errorf("PubSubTopic = %q, want calevents", cfg.PubSubTopic)
	}

	// Options without a project leave the bridge disabled without error.
	write(t, path, "pubsub_topic: ignored\n")
	cfg, err = Load(path)
	if err != nil {
		t.Fatalf("Load (disabled): %v", err)
	}
	if cfg.PubSubProject != "" {
		t.Errorf("PubSubProject = %q, want empty", cfg.PubSubProject)
	}
}

func TestPubSubEmptyTopic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "pubsub_project: my-project\npubsub_topic: \"\"\n")

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for empty pubsub_topic")
	}
}

func TestPubSubMissingCredentials(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, `
pubsub_project: my-project
pubsub_credentials_file: /does/not/exist.json
`)

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for missing credentials file")
	}
}

func TestKafkaConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, `
kafka_brokers: ["broker-1:9092", "broker-2:9092"]
kafka_topic: my-topic
kafka_client_id: my-client
kafka_username: user
kafka_password: secret
kafka_tls: true
`)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.KafkaBrokers) != 2 || cfg.KafkaBrokers[0] != "broker-1:9092" || cfg.KafkaBrokers[1] != "broker-2:9092" {
		t.Errorf("KafkaBrokers = %v", cfg.KafkaBrokers)
	}
	if cfg.KafkaTopic != "my-topic" || cfg.KafkaClientID != "my-client" {
		t.Errorf("topic/client = %q / %q", cfg.KafkaTopic, cfg.KafkaClientID)
	}
	if cfg.KafkaUsername != "user" || cfg.KafkaPassword != "secret" {
		t.Errorf("username/password = %q / %q", cfg.KafkaUsername, cfg.KafkaPassword)
	}
	if !cfg.KafkaTLS {
		t.Error("KafkaTLS = false, want true")
	}
}

func TestKafkaDefaultsAndDisabled(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "kafka_brokers: ['localhost:9092']\n")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.KafkaTopic != "calevents" || cfg.KafkaClientID != "calevents" {
		t.Errorf("topic/client = %q / %q", cfg.KafkaTopic, cfg.KafkaClientID)
	}

	// Options without brokers leave the bridge disabled without error.
	write(t, path, "kafka_topic: ignored\n")
	cfg, err = Load(path)
	if err != nil {
		t.Fatalf("Load (disabled): %v", err)
	}
	if len(cfg.KafkaBrokers) != 0 {
		t.Errorf("KafkaBrokers = %v, want empty", cfg.KafkaBrokers)
	}
}

func TestKafkaEmptyTopic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "kafka_brokers: ['localhost:9092']\nkafka_topic: \"\"\n")

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for empty kafka_topic")
	}
}

func TestKafkaInvalidBroker(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "kafka_brokers: [\"not-host-port\"]\n")

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for broker without host:port")
	}
}

func TestInvalidWebhook(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write(t, path, "webhook_url: not-a-url\n")

	if _, err := Load(path); err == nil {
		t.Fatalf("expected error for invalid webhook url")
	}
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
}
