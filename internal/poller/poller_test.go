package poller

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"calevents/internal/calendar"
	"calevents/internal/diff"
	"calevents/internal/state"
)

type fakeClock struct{ t time.Time }

func (c fakeClock) Now() time.Time { return c.t }

var (
	_ Sink  = (*recordingSink)(nil)
	_ Store = (*memStore)(nil)
)

type fakeReader struct {
	snapshot calendar.Snapshot
	err      error
}

func (f fakeReader) Read(context.Context) (calendar.Snapshot, error) {
	return f.snapshot, f.err
}

type fakeFullReader struct {
	fakeReader
	all      calendar.Snapshot
	allErr   error
	swept    chan struct{}
	allReads int
}

func (f *fakeFullReader) ReadAll(context.Context) (calendar.Snapshot, error) {
	f.allReads++
	if f.swept != nil {
		select {
		case f.swept <- struct{}{}:
		default:
		}
	}
	if f.allErr != nil {
		return calendar.Snapshot{}, f.allErr
	}
	return f.all, nil
}

type recordingSink struct {
	calls [][]diff.Change
	err   error
}

func (s *recordingSink) Publish(_ context.Context, changes []diff.Change) error {
	if s.err != nil {
		return s.err
	}
	s.calls = append(s.calls, append([]diff.Change(nil), changes...))
	return nil
}

type memStore struct {
	state  *state.State
	exists bool
	saves  int
}

func (m *memStore) Load() (*state.State, bool, error) {
	if m.state == nil {
		return state.New(), m.exists, nil
	}
	return m.state, m.exists, nil
}

func (m *memStore) Save(s *state.State) error {
	m.saves++
	m.state = s
	m.exists = true
	return nil
}

func event(id, title string) calendar.Event {
	start := time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)
	return calendar.Event{
		ID:       id,
		Calendar: "Work",
		Title:    title,
		Start:    start,
		End:      start.Add(time.Hour),
	}
}

func newTestPoller(t *testing.T, reader calendar.Reader, sink Sink, store Store, mutate ...func(*Options)) *Poller {
	t.Helper()
	opts := Options{
		Reader:   reader,
		Sink:     sink,
		Store:    store,
		Interval: time.Minute,
	}
	for _, fn := range mutate {
		fn(&opts)
	}
	p, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return p
}

func snapshot(events ...calendar.Event) calendar.Snapshot {
	return calendar.Snapshot{Events: events}
}

func TestNewRequiresStore(t *testing.T) {
	_, err := New(Options{Reader: fakeReader{}, Interval: time.Minute})
	if err == nil {
		t.Fatal("expected an error when Store is nil")
	}
}

func TestPollOnceEstablishesBaseline(t *testing.T) {
	store := &memStore{}
	sink := &recordingSink{}
	p := newTestPoller(t, fakeReader{snapshot: snapshot(event("1", "a"))}, sink, store)

	if err := p.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if len(sink.calls) != 0 {
		t.Fatalf("baseline poll should not publish, got %d calls", len(sink.calls))
	}
	if store.saves != 1 {
		t.Fatalf("saves = %d, want 1", store.saves)
	}
	if len(store.state.Events) != 1 {
		t.Fatalf("persisted %d events, want 1", len(store.state.Events))
	}
}

func TestPollOnceEmitOnFirstPoll(t *testing.T) {
	store := &memStore{}
	sink := &recordingSink{}
	p := newTestPoller(t, fakeReader{snapshot: snapshot(event("1", "a"))}, sink, store,
		func(o *Options) { o.EmitOnFirstPoll = true })

	if err := p.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if len(sink.calls) != 1 || len(sink.calls[0]) != 1 {
		t.Fatalf("calls = %+v, want one poll of one change", sink.calls)
	}
	if sink.calls[0][0].Type != diff.Added {
		t.Fatalf("change type = %q, want %q", sink.calls[0][0].Type, diff.Added)
	}
}

func TestPollOncePublishesChanges(t *testing.T) {
	store := &memStore{state: state.New(), exists: true}
	sink := &recordingSink{}
	p := newTestPoller(t, fakeReader{snapshot: snapshot(event("1", "a"))}, sink, store)

	if err := p.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if len(sink.calls) != 1 || len(sink.calls[0]) != 1 {
		t.Fatalf("calls = %+v, want one poll of one change", sink.calls)
	}
	if sink.calls[0][0].Type != diff.Added {
		t.Fatalf("change type = %q, want %q", sink.calls[0][0].Type, diff.Added)
	}
	if store.saves != 1 {
		t.Fatalf("saves = %d, want 1", store.saves)
	}
}

func TestPollOnceNoChangesDoesNotPublish(t *testing.T) {
	ev := event("1", "a")
	prev := state.New()
	prev.Events[ev.ID] = state.StoredEvent{Event: ev, Hash: ev.Hash()}
	store := &memStore{state: prev, exists: true}
	sink := &recordingSink{}
	p := newTestPoller(t, fakeReader{snapshot: snapshot(ev)}, sink, store)

	if err := p.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if len(sink.calls) != 0 {
		t.Fatalf("unchanged poll should not publish, got %d calls", len(sink.calls))
	}
	if store.saves != 1 {
		t.Fatalf("saves = %d, want 1", store.saves)
	}
}

func TestPollOnceRetriesWhenPublishFails(t *testing.T) {
	store := &memStore{state: state.New(), exists: true}
	sink := &recordingSink{err: errors.New("broker down")}
	p := newTestPoller(t, fakeReader{snapshot: snapshot(event("1", "a"))}, sink, store)
	ctx := context.Background()

	if err := p.PollOnce(ctx); err == nil {
		t.Fatal("expected publish error")
	}
	if store.saves != 0 {
		t.Fatalf("state must not advance on publish failure, saves = %d", store.saves)
	}

	sink.err = nil
	if err := p.PollOnce(ctx); err != nil {
		t.Fatalf("retry PollOnce: %v", err)
	}
	if len(sink.calls) != 1 || len(sink.calls[0]) != 1 {
		t.Fatalf("calls = %+v, want the change retried once", sink.calls)
	}
	if store.saves != 1 {
		t.Fatalf("saves = %d, want 1 after successful retry", store.saves)
	}
}

func TestPollOnceUsesClock(t *testing.T) {
	fixed := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	store := &memStore{state: state.New(), exists: true}
	sink := &recordingSink{}
	p := newTestPoller(t, fakeReader{snapshot: snapshot(event("1", "a"))}, sink, store,
		func(o *Options) { o.Clock = fakeClock{t: fixed} })

	if err := p.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if len(sink.calls) != 1 || len(sink.calls[0]) != 1 {
		t.Fatalf("calls = %+v, want one poll of one change", sink.calls)
	}
	got := sink.calls[0][0]
	if !got.DetectedAt.Equal(fixed) {
		t.Errorf("DetectedAt = %s, want %s", got.DetectedAt, fixed)
	}
	if want := strconv.FormatInt(fixed.UnixNano(), 10); got.PollID != want {
		t.Errorf("PollID = %q, want %q", got.PollID, want)
	}
}

func TestPollOnceNilSinkIsNoop(t *testing.T) {
	store := &memStore{state: state.New(), exists: true}
	p := newTestPoller(t, fakeReader{snapshot: snapshot(event("1", "a"))}, nil, store)

	if err := p.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce with default sink: %v", err)
	}
	if store.saves != 1 {
		t.Fatalf("saves = %d, want 1", store.saves)
	}
}

func TestNewRequiresFullReaderForSweep(t *testing.T) {
	_, err := New(Options{
		Reader:   fakeReader{},
		Store:    &memStore{},
		Interval: time.Minute,
		Sweep:    true,
	})
	if err == nil {
		t.Fatal("expected an error when sweep is enabled without full-read support")
	}
}

func TestPollOnceWithSweepRetainsOutOfWindowEvent(t *testing.T) {
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	old := event("old", "old")
	old.Start = now.Add(-48 * time.Hour)
	old.End = old.Start.Add(time.Hour)
	current := event("current", "current")
	current.Start = now
	current.End = now.Add(time.Hour)

	prev := state.New()
	for _, ev := range []calendar.Event{old, current} {
		prev.Events[ev.ID] = state.StoredEvent{Event: ev, Hash: ev.Hash()}
	}
	store := &memStore{state: prev, exists: true}
	sink := &recordingSink{}
	full := &fakeFullReader{fakeReader: fakeReader{snapshot: snapshot()}, all: snapshot()}
	p := newTestPoller(t, full, sink, store, func(o *Options) {
		o.Sweep = true
		o.Clock = fakeClock{t: now}
		o.Lookback = time.Hour
		o.Lookahead = time.Hour
		o.IncludeRemoved = true
	})

	if err := p.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if len(sink.calls) != 1 || len(sink.calls[0]) != 1 || sink.calls[0][0].Event.ID != "current" {
		t.Fatalf("calls = %+v, want only the in-window event removed", sink.calls)
	}
	if _, ok := store.state.Events["old"]; !ok {
		t.Fatalf("out-of-window event should be retained")
	}
}

func TestSweepOnceEmitsOlderUpdate(t *testing.T) {
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	old := event("old", "before")
	old.Start = now.Add(-48 * time.Hour)
	old.End = old.Start.Add(time.Hour)
	updated := old
	updated.Title = "after"

	prev := state.New()
	prev.Events[old.ID] = state.StoredEvent{Event: old, Hash: old.Hash()}
	store := &memStore{state: prev, exists: true}
	sink := &recordingSink{}
	full := &fakeFullReader{fakeReader: fakeReader{snapshot: snapshot()}, all: snapshot(updated)}
	p := newTestPoller(t, full, sink, store, func(o *Options) {
		o.Sweep = true
		o.Clock = fakeClock{t: now}
		o.Lookback = time.Hour
	})

	if err := p.SweepOnce(context.Background()); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if len(sink.calls) != 1 || len(sink.calls[0]) != 1 || sink.calls[0][0].Type != diff.Updated {
		t.Fatalf("calls = %+v, want one updated change", sink.calls)
	}
	if got := store.state.Events["old"].Event.Title; got != "after" {
		t.Fatalf("persisted title = %q, want after", got)
	}
}

func TestFirstSweepSuppressesAddedButReportsUpdates(t *testing.T) {
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	current := event("current", "current")
	current.Start = now
	current.End = now.Add(time.Hour)
	currentChanged := current
	currentChanged.Title = "current changed"
	old := event("old", "old")
	old.Start = now.Add(-48 * time.Hour)
	old.End = old.Start.Add(time.Hour)
	updated := old
	updated.Title = "updated"

	store := &memStore{}
	sink := &recordingSink{}
	full := &fakeFullReader{
		fakeReader: fakeReader{snapshot: snapshot(current)},
		all:        snapshot(currentChanged, old),
	}
	p := newTestPoller(t, full, sink, store, func(o *Options) {
		o.Sweep = true
		o.Clock = fakeClock{t: now}
	})

	if err := p.PollOnce(context.Background()); err != nil {
		t.Fatalf("PollOnce: %v", err)
	}
	if err := p.SweepOnce(context.Background()); err != nil {
		t.Fatalf("first SweepOnce: %v", err)
	}
	if len(sink.calls) != 1 || len(sink.calls[0]) != 1 || sink.calls[0][0].Type != diff.Updated {
		t.Fatalf("calls = %+v, want only the in-window update", sink.calls)
	}
	if len(store.state.Events) != 2 {
		t.Fatalf("persisted %d events, want 2", len(store.state.Events))
	}
	if store.state.LastSweepAt.IsZero() {
		t.Fatalf("expected LastSweepAt to be persisted")
	}

	full.all = snapshot(currentChanged, updated)
	if err := p.SweepOnce(context.Background()); err != nil {
		t.Fatalf("second SweepOnce: %v", err)
	}
	if len(sink.calls) != 2 || len(sink.calls[1]) != 1 || sink.calls[1][0].Type != diff.Updated {
		t.Fatalf("calls = %+v, want one updated change after the baseline sweep", sink.calls)
	}
}

func TestRunSchedulesSweeps(t *testing.T) {
	full := &fakeFullReader{
		fakeReader: fakeReader{snapshot: snapshot(event("1", "a"))},
		all:        snapshot(event("1", "a")),
		swept:      make(chan struct{}, 4),
	}
	store := &memStore{}
	p := newTestPoller(t, full, &recordingSink{}, store, func(o *Options) {
		o.Sweep = true
		o.Interval = time.Hour
		o.SweepInitialDelay = 10 * time.Millisecond
		o.SweepInterval = 20 * time.Millisecond
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	for i := 0; i < 2; i++ {
		select {
		case <-full.swept:
		case <-time.After(2 * time.Second):
			cancel()
			<-done
			t.Fatalf("timed out waiting for sweep %d", i+1)
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
}
