package poller

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"calendarpoll/internal/calendar"
	"calendarpoll/internal/diff"
	"calendarpoll/internal/emit"
	"calendarpoll/internal/state"
)

// Poller periodically reads calendars, diffs them against the previous
// persisted state, and emits detected changes.
type Poller struct {
	reader          calendar.Reader
	sink            emit.Sink
	logger          *slog.Logger
	statePath       string
	interval        time.Duration
	includeRemoved  bool
	emitOnFirstPoll bool
	triggers        <-chan struct{}

	state    *state.State
	hasState bool
}

// Options configures a Poller.
type Options struct {
	Reader          calendar.Reader
	Sink            emit.Sink
	Logger          *slog.Logger
	StatePath       string
	Interval        time.Duration
	IncludeRemoved  bool
	EmitOnFirstPoll bool
	// Triggers delivers optional immediate-poll signals (e.g. from a file watcher).
	Triggers <-chan struct{}
}

// New creates a Poller and loads any previously persisted state.
func New(opts Options) (*Poller, error) {
	if opts.Reader == nil {
		return nil, fmt.Errorf("reader is required")
	}
	if opts.Sink == nil {
		opts.Sink = emit.Multi{}
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Interval <= 0 {
		return nil, fmt.Errorf("interval must be > 0")
	}
	if opts.StatePath == "" {
		return nil, fmt.Errorf("state path is required")
	}

	prev, exists, err := state.Load(opts.StatePath)
	if err != nil {
		return nil, err
	}

	return &Poller{
		reader:          opts.Reader,
		sink:            opts.Sink,
		logger:          opts.Logger,
		statePath:       opts.StatePath,
		interval:        opts.Interval,
		includeRemoved:  opts.IncludeRemoved,
		emitOnFirstPoll: opts.EmitOnFirstPoll,
		triggers:        opts.Triggers,
		state:           prev,
		hasState:        exists,
	}, nil
}

// Run performs an immediate poll, then polls on the configured interval and/or
// when a trigger signal arrives, until ctx is cancelled. Read/emit errors are
// logged and the loop continues.
func (p *Poller) Run(ctx context.Context) error {
	if err := p.PollOnce(ctx); err != nil {
		p.logger.Error("poll failed", "error", err)
	}

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			p.logger.Info("shutting down")
			return nil
		case <-ticker.C:
			if err := p.PollOnce(ctx); err != nil {
				p.logger.Error("poll failed", "error", err)
			}
		case _, ok := <-p.triggers:
			if !ok {
				p.triggers = nil
				continue
			}
			p.logger.Debug("change detected, polling")
			if err := p.PollOnce(ctx); err != nil {
				p.logger.Error("poll failed", "error", err)
			}
		}
	}
}

// PollOnce performs a single read/diff/emit/save cycle.
func (p *Poller) PollOnce(ctx context.Context) error {
	now := time.Now().UTC()
	pollID := strconv.FormatInt(now.UnixNano(), 10)

	snapshot, err := p.reader.Read(ctx)
	if err != nil {
		return fmt.Errorf("read calendars: %w", err)
	}

	changes, nextEvents := diff.Compute(p.state, snapshot.Events, pollID, now, p.includeRemoved)
	next := &state.State{
		Version:    state.Version,
		UpdatedAt:  now,
		LastPollID: pollID,
		Events:     nextEvents,
	}

	firstRun := !p.hasState
	if firstRun && !p.emitOnFirstPoll {
		p.logger.Info("baseline established", "events", len(nextEvents))
		return p.save(next)
	}

	if len(changes) == 0 {
		p.logger.Debug("no changes detected", "events", len(nextEvents))
		return p.save(next)
	}

	p.logger.Info("changes detected", "count", len(changes))
	if err := p.sink.Publish(ctx, changes); err != nil {
		// Deliberately do not advance state so the changes are retried on the
		// next poll (at-least-once delivery).
		return fmt.Errorf("emit changes: %w", err)
	}

	return p.save(next)
}

func (p *Poller) save(next *state.State) error {
	if err := state.Save(p.statePath, next); err != nil {
		return fmt.Errorf("save state: %w", err)
	}
	p.state = next
	p.hasState = true
	return nil
}
