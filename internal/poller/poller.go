package poller

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"calevents/internal/calendar"
	"calevents/internal/diff"
	"calevents/internal/state"
)

// Sink publishes the changes detected during a poll. Implementations live in
// the emit package; the poller depends only on this port.
type Sink interface {
	Publish(ctx context.Context, changes []diff.Change) error
}

// Store persists poll state between runs. The bool returned by Load reports
// whether a previous state existed, so the first poll can establish a baseline.
type Store interface {
	Load() (*state.State, bool, error)
	Save(*state.State) error
}

// Clock supplies the current time. It exists so poll cycles can be tested
// deterministically.
type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

const (
	// defaultSweepInitialDelay gives startup sync and the first baseline poll
	// time to settle before the initial full sweep.
	defaultSweepInitialDelay = time.Minute
	// defaultSweepInterval allows at most three sweeps per 24 hours.
	defaultSweepInterval = 8 * time.Hour
)

// discardSink is the default Sink when none is configured.
type discardSink struct{}

func (discardSink) Publish(context.Context, []diff.Change) error { return nil }

// Poller periodically reads calendars, diffs them against the previous
// persisted state, and emits detected changes.
type Poller struct {
	reader          calendar.Reader
	fullReader      calendar.FullReader
	sink            Sink
	store           Store
	clock           Clock
	logger          *slog.Logger
	interval        time.Duration
	includeRemoved  bool
	emitOnFirstPoll bool
	triggers        <-chan struct{}
	sweep           bool
	sweepInitial    time.Duration
	sweepInterval   time.Duration
	lookback        time.Duration
	lookahead       time.Duration

	state    *state.State
	hasState bool
}

// Options configures a Poller.
type Options struct {
	Reader calendar.Reader
	Sink   Sink
	Store  Store
	Clock  Clock
	Logger *slog.Logger
	// Interval is the polling period. Triggers can shorten it.
	Interval        time.Duration
	IncludeRemoved  bool
	EmitOnFirstPoll bool
	// Triggers delivers optional immediate-poll signals (e.g. from a file watcher).
	Triggers <-chan struct{}
	// Sweep enables periodic full reads that ignore the reader's time window.
	Sweep bool
	// SweepInitialDelay is the delay before the first sweep (default 1m).
	SweepInitialDelay time.Duration
	// SweepInterval is the time between sweeps (default 8h, i.e. up to 3/day).
	SweepInterval time.Duration
	// Lookback and Lookahead mirror the reader's time window. They let regular
	// polls keep swept events that are currently outside the window.
	Lookback  time.Duration
	Lookahead time.Duration
}

// New creates a Poller and loads any previously persisted state.
func New(opts Options) (*Poller, error) {
	if opts.Reader == nil {
		return nil, fmt.Errorf("reader is required")
	}
	if opts.Sink == nil {
		opts.Sink = discardSink{}
	}
	if opts.Store == nil {
		return nil, fmt.Errorf("store is required")
	}
	if opts.Clock == nil {
		opts.Clock = realClock{}
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Interval <= 0 {
		return nil, fmt.Errorf("interval must be > 0")
	}

	prev, exists, err := opts.Store.Load()
	if err != nil {
		return nil, err
	}

	p := &Poller{
		reader:          opts.Reader,
		sink:            opts.Sink,
		store:           opts.Store,
		clock:           opts.Clock,
		logger:          opts.Logger,
		interval:        opts.Interval,
		includeRemoved:  opts.IncludeRemoved,
		emitOnFirstPoll: opts.EmitOnFirstPoll,
		triggers:        opts.Triggers,
		sweep:           opts.Sweep,
		sweepInitial:    opts.SweepInitialDelay,
		sweepInterval:   opts.SweepInterval,
		lookback:        opts.Lookback,
		lookahead:       opts.Lookahead,
		state:           prev,
		hasState:        exists,
	}
	if p.sweep {
		full, ok := opts.Reader.(calendar.FullReader)
		if !ok {
			return nil, fmt.Errorf("sweep requires a reader with full-read support")
		}
		p.fullReader = full
		if p.sweepInitial <= 0 {
			p.sweepInitial = defaultSweepInitialDelay
		}
		if p.sweepInterval <= 0 {
			p.sweepInterval = defaultSweepInterval
		}
	}
	return p, nil
}

// Run performs an immediate poll, then polls on the configured interval and/or
// when a trigger signal arrives, until ctx is cancelled. When enabled, full
// sweeps run once after the initial delay and then on the sweep interval.
// Read/emit errors are logged and the loop continues.
func (p *Poller) Run(ctx context.Context) error {
	if err := p.PollOnce(ctx); err != nil {
		p.logger.Error("poll failed", "error", err)
	}

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	var (
		sweepTimer *time.Timer
		sweepC     <-chan time.Time
	)
	if p.sweep {
		sweepTimer = time.NewTimer(p.sweepInitial)
		sweepC = sweepTimer.C
		defer sweepTimer.Stop()
	}

	for {
		select {
		case <-ctx.Done():
			p.logger.Info("shutting down")
			return nil
		case <-ticker.C:
			if err := p.PollOnce(ctx); err != nil {
				p.logger.Error("poll failed", "error", err)
			}
		case <-sweepC:
			p.logger.Info("starting full sweep")
			if err := p.SweepOnce(ctx); err != nil {
				p.logger.Error("sweep failed", "error", err)
			}
			sweepTimer.Reset(p.sweepInterval)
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

// PollOnce performs a single read/diff/emit/save cycle. When sweeps are
// enabled, regular polls are windowed and leave swept events outside the
// window in place.
func (p *Poller) PollOnce(ctx context.Context) error {
	now := p.clock.Now().UTC()
	snapshot, err := p.reader.Read(ctx)
	if err != nil {
		return fmt.Errorf("read calendars: %w", err)
	}
	return p.apply(ctx, snapshot, now, p.sweep, false)
}

// SweepOnce performs a full read/diff/emit/save cycle, ignoring the reader's
// normal time window. It reconciles older events with the persisted state.
func (p *Poller) SweepOnce(ctx context.Context) error {
	if p.fullReader == nil {
		return fmt.Errorf("sweep requires a reader with full-read support")
	}

	now := p.clock.Now().UTC()
	snapshot, err := p.fullReader.ReadAll(ctx)
	if err != nil {
		return fmt.Errorf("sweep read calendars: %w", err)
	}
	return p.apply(ctx, snapshot, now, false, true)
}

func (p *Poller) apply(ctx context.Context, snapshot calendar.Snapshot, now time.Time, windowed, sweep bool) error {
	pollID := strconv.FormatInt(now.UnixNano(), 10)

	var (
		changes    []diff.Change
		nextEvents map[string]state.StoredEvent
	)
	if windowed {
		changes, nextEvents = diff.ComputeWindowed(p.state, snapshot.Events, pollID, now, p.includeRemoved, func(ev calendar.Event) bool {
			return p.inWindow(ev, now)
		})
	} else {
		changes, nextEvents = diff.Compute(p.state, snapshot.Events, pollID, now, p.includeRemoved)
	}

	next := &state.State{
		Version:     state.Version,
		UpdatedAt:   now,
		LastPollID:  pollID,
		LastSweepAt: p.state.LastSweepAt,
		Events:      nextEvents,
	}
	if sweep {
		next.LastSweepAt = now
		// The first full sweep expands the baseline with events that were never
		// tracked. Suppress those historical additions but still report updates
		// and removals detected against the existing state.
		if p.state.LastSweepAt.IsZero() {
			changes = withoutAdded(changes)
		}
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

// withoutAdded removes added changes, keeping updates and removals.
func withoutAdded(changes []diff.Change) []diff.Change {
	filtered := changes[:0]
	for _, c := range changes {
		if c.Type != diff.Added {
			filtered = append(filtered, c)
		}
	}
	return filtered
}

// inWindow reports whether an event falls inside the reader's configured time
// window. A zero bound means unbounded on that side.
func (p *Poller) inWindow(ev calendar.Event, now time.Time) bool {
	if p.lookback > 0 && ev.Start.Before(now.Add(-p.lookback)) {
		return false
	}
	if p.lookahead > 0 && ev.Start.After(now.Add(p.lookahead)) {
		return false
	}
	return true
}

func (p *Poller) save(next *state.State) error {
	if err := p.store.Save(next); err != nil {
		return fmt.Errorf("save state: %w", err)
	}
	p.state = next
	p.hasState = true
	return nil
}
