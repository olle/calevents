package calendar

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Event is a single calendar item normalized into an implementation-agnostic
// shape. Readers are expected to populate every field they can; the Hash
// method is what the poller uses to detect changes between polls.
type Event struct {
	ID           string    `json:"id"`
	Calendar     string    `json:"calendar"`
	Title        string    `json:"title"`
	Location     string    `json:"location,omitempty"`
	Start        time.Time `json:"start"`
	End          time.Time `json:"end"`
	AllDay       bool      `json:"all_day"`
	URL          string    `json:"url,omitempty"`
	Notes        string    `json:"notes,omitempty"`
	Recurring    bool      `json:"recurring"`
	LastModified time.Time `json:"last_modified"`
}

// Hash returns a stable content hash for the event. It deliberately covers
// every exposed field (including LastModified) so that changes to fields the
// tool does not surface still register as an update.
func (e Event) Hash() string {
	b, err := json.Marshal(e)
	if err != nil {
		// Event is a plain struct of marshalable types; this cannot fail.
		panic(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
