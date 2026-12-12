package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"calevents/internal/calendar"
)

// Version is the on-disk state schema version.
const Version = 1

// StoredEvent is a persisted event together with the hash it had when stored.
type StoredEvent struct {
	Event calendar.Event `json:"event"`
	Hash  string         `json:"hash"`
}

// State is the persisted result of the previous poll. Events is keyed by
// calendar.Event.ID.
type State struct {
	Version     int                    `json:"version"`
	UpdatedAt   time.Time              `json:"updated_at"`
	LastPollID  string                 `json:"last_poll_id"`
	LastSweepAt time.Time              `json:"last_sweep_at,omitempty"`
	Events      map[string]StoredEvent `json:"events"`
}

// New returns an empty state.
func New() *State {
	return &State{Version: Version, Events: map[string]StoredEvent{}}
}

// Load reads state from path. The bool reports whether a state file existed;
// when it does not, an empty state is returned with exists=false so callers can
// treat the next poll as the baseline.
func Load(path string) (*State, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return New(), false, nil
		}
		return nil, false, fmt.Errorf("read state %q: %w", path, err)
	}

	var s State
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, false, fmt.Errorf("parse state %q: %w", path, err)
	}
	if s.Events == nil {
		s.Events = map[string]StoredEvent{}
	}
	if s.Version == 0 {
		s.Version = Version
	}
	return &s, true, nil
}

// Save writes state atomically, creating the parent directory if needed.
func Save(path string, s *State) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create state dir %q: %w", dir, err)
	}

	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".state-*.json")
	if err != nil {
		return fmt.Errorf("create temp state: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("write temp state: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp state: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("replace state %q: %w", path, err)
	}
	return nil
}
