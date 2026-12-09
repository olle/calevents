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
	if cfg.WatchDebounce != 250*time.Millisecond {
		t.Errorf("WatchDebounce = %s, want 250ms", cfg.WatchDebounce)
	}
	if cfg.WebhookTimeout != 10*time.Second {
		t.Errorf("WebhookTimeout = %s, want 10s", cfg.WebhookTimeout)
	}
	if cfg.EmitMode != "changes" {
		t.Errorf("EmitMode = %q, want changes", cfg.EmitMode)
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
	write(t, path, "state_path: ~/calendarpoll/state.json\n")

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if want := filepath.Join(home, "calendarpoll", "state.json"); cfg.StatePath != want {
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
	if cfg.EmitMode != "stats" {
		t.Errorf("EmitMode = %q, want stats", cfg.EmitMode)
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
