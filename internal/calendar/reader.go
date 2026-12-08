package calendar

import (
	"context"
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
