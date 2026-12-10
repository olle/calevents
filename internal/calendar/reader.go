package calendar

import (
	"context"
	"io"
	"time"
)

// Snapshot is the complete set of events observed during a single read.
type Snapshot struct {
	TakenAt time.Time
	Events  []Event
}

// Reader abstracts where calendar events come from. The initial implementation
// reads the macOS Calendar SQLite database, but any backend (for example an
// EventKit-based reader) can satisfy this interface without changing the
// poller, diff, or emitter layers.
type Reader interface {
	Read(ctx context.Context) (Snapshot, error)
}

// Source is a Reader that owns resources and must be closed.
type Source interface {
	Reader
	io.Closer
}

// Notifier optionally signals when a source may have new data available.
type Notifier interface {
	Changes() <-chan struct{}
}
