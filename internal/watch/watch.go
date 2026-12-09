package watch

import (
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

// DefaultDebounce is used when the configured debounce is not positive.
const DefaultDebounce = 250 * time.Millisecond

// Watcher watches the directory containing the Calendar database and signals
// when the database, its WAL, or its SHM file changes. The directory is watched
// (rather than the individual files) because file watches break when SQLite
// renames or replaces the WAL during checkpoints.
type Watcher struct {
	fsw      *fsnotify.Watcher
	names    map[string]struct{}
	debounce time.Duration
	logger   *slog.Logger
	events   chan struct{}
	done     chan struct{}
	closeOnce sync.Once
}

// New starts watching the directory that contains dbPath. Signals are delivered
// on the channel returned by Events and are debounced to coalesce write bursts.
func New(dbPath string, debounce time.Duration, logger *slog.Logger) (*Watcher, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if debounce <= 0 {
		debounce = DefaultDebounce
	}

	abs, err := filepath.Abs(dbPath)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(abs)
	base := filepath.Base(abs)

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	if err := fsw.Add(dir); err != nil {
		fsw.Close()
		return nil, err
	}

	w := &Watcher{
		fsw: fsw,
		names: map[string]struct{}{
			base:             {},
			base + "-wal":    {},
			base + "-shm":    {},
		},
		debounce: debounce,
		logger:   logger,
		events:   make(chan struct{}, 1),
		done:     make(chan struct{}),
	}
	go w.loop()
	return w, nil
}

// Events returns the channel on which change signals are delivered.
func (w *Watcher) Events() <-chan struct{} { return w.events }

// Close stops watching and releases resources.
func (w *Watcher) Close() error {
	w.closeOnce.Do(func() { close(w.done) })
	return w.fsw.Close()
}

func (w *Watcher) loop() {
	var (
		timer  *time.Timer
		timerC <-chan time.Time
	)
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for {
		select {
		case <-w.done:
			return
		case ev, ok := <-w.fsw.Events:
			if !ok {
				return
			}
			if !w.relevant(ev.Name) {
				continue
			}
			if ev.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename|fsnotify.Remove) == 0 {
				continue
			}
			if timer == nil {
				timer = time.NewTimer(w.debounce)
			} else {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(w.debounce)
			}
			timerC = timer.C
		case err, ok := <-w.fsw.Errors:
			if !ok {
				return
			}
			if err != nil {
				w.logger.Warn("file watcher error", "error", err)
			}
		case <-timerC:
			timer = nil
			timerC = nil
			select {
			case w.events <- struct{}{}:
			default:
			}
		}
	}
}

func (w *Watcher) relevant(name string) bool {
	_, ok := w.names[filepath.Base(name)]
	return ok
}
