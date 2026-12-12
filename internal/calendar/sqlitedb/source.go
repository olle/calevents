package sqlitedb

import (
	"log/slog"
	"time"

	"calevents/internal/calendar"
	"calevents/internal/watch"
)

var (
	_ calendar.Source     = (*Source)(nil)
	_ calendar.FullReader = (*Source)(nil)
	_ calendar.Notifier   = (*Source)(nil)
)

// SourceOptions configures a Source: a SQLite reader plus an optional watcher
// over the database files.
type SourceOptions struct {
	Reader        Options
	Watch         bool
	WatchDebounce time.Duration
	Logger        *slog.Logger
}

// Source combines a SQLite calendar reader with a watcher over the database
// files, so callers wire a single object instead of knowing the database path
// and file layout. When watching is enabled it satisfies calendar.Notifier.
type Source struct {
	*Reader
	watcher *watch.Watcher
}

// NewSource opens the calendar database and, when requested, starts watching it
// for changes. A watcher that fails to start is logged and skipped so polling
// still works.
func NewSource(opts SourceOptions) (*Source, error) {
	reader, err := New(opts.Reader)
	if err != nil {
		return nil, err
	}

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	src := &Source{Reader: reader}
	if opts.Watch {
		w, err := watch.New(opts.Reader.Path, opts.WatchDebounce, logger)
		if err != nil {
			logger.Warn("file watcher unavailable, falling back to polling", "error", err)
		} else {
			src.watcher = w
			logger.Debug("file watcher enabled", "path", opts.Reader.Path, "debounce", opts.WatchDebounce)
		}
	}
	return src, nil
}

// Changes returns the channel of change signals, or nil when not watching.
func (s *Source) Changes() <-chan struct{} {
	if s.watcher == nil {
		return nil
	}
	return s.watcher.Events()
}

// Close releases the watcher and the database handle.
func (s *Source) Close() error {
	if s.watcher != nil {
		_ = s.watcher.Close()
	}
	return s.Reader.Close()
}
