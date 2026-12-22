// Package capabilities stores time-bounded evidence about what a remote XMPP
// entity has advertised. An advertisement is evidence for choosing a feature,
// never authority for an access-control or privacy decision.
package capabilities

import (
	"sync"
	"time"
)

// Feature identifies one XMPP namespace or capability advertised via
// service discovery (XEP-0030).
type Feature string

const (
	XHTMLIM    Feature = "http://jabber.org/protocol/xhtml-im" // XEP-0071
	MAM        Feature = "urn:xmpp:mam:2"                      // XEP-0313
	Blocking   Feature = "urn:xmpp:blocking"                   // XEP-0191
	MUC        Feature = "http://jabber.org/protocol/muc"      // XEP-0045
	OccupantID Feature = "urn:xmpp:occupant-id:0"              // XEP-0421
	HTTPUpload Feature = "urn:xmpp:http:upload:0"              // XEP-0363
	// MUCAvatar is XEP-0486 advertised as vCard-temp support on the room or
	// service together with a roominfo avatar hash when one is set.
	MUCAvatar Feature = "vcard-temp"
)

// Set is cached disco#info evidence for one entity. Expiry prevents stale
// advertisements from authorizing features after a server or room change.
type Set struct {
	Entity    string    `json:"entity"`
	Features  []Feature `json:"features"`
	Source    string    `json:"source"`
	Observed  time.Time `json:"observed"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Has reports whether this evidence explicitly contains feature.
func (s Set) Has(feature Feature) bool {
	for _, f := range s.Features {
		if f == feature {
			return true
		}
	}
	return false
}

// Table is a concurrency-safe in-memory view of persisted capability sets.
type Table struct {
	mu      sync.RWMutex
	entries map[string]Set
	now     func() time.Time
}

// NewTable returns an empty evidence table using now as its clock.
func NewTable(now func() time.Time) *Table {
	if now == nil {
		now = time.Now
	}
	return &Table{entries: make(map[string]Set), now: now}
}

// Put stores or replaces one entity's evidence.
func (t *Table) Put(set Set) {
	if t == nil || set.Entity == "" {
		return
	}
	if set.Observed.IsZero() {
		set.Observed = t.now()
	}
	if len(set.Features) > 256 {
		set.Features = append([]Feature(nil), set.Features[:256]...)
	} else {
		set.Features = append([]Feature(nil), set.Features...)
	}
	t.mu.Lock()
	t.entries[set.Entity] = set
	t.mu.Unlock()
}

// Get returns non-expired evidence for entity.
func (t *Table) Get(entity string) (Set, bool) {
	if t == nil {
		return Set{}, false
	}
	t.mu.RLock()
	set, ok := t.entries[entity]
	t.mu.RUnlock()
	if !ok || (set.ExpiresAt.IsZero() || !t.now().Before(set.ExpiresAt)) {
		return Set{}, false
	}
	set.Features = append([]Feature(nil), set.Features...)
	return set, true
}

// Has returns whether the entity is known and whether the evidence contains
// feature. Unknown evidence is never treated as support.
func (t *Table) Has(entity string, feature Feature) (supported, known bool) {
	set, ok := t.Get(entity)
	if !ok {
		return false, false
	}
	return set.Has(feature), true
}

// Invalidate drops cached evidence for one entity.
func (t *Table) Invalidate(entity string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.entries, entity)
	t.mu.Unlock()
}

// InvalidateAll drops all cached evidence, for example after reconnecting.
func (t *Table) InvalidateAll() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.entries = make(map[string]Set)
	t.mu.Unlock()
}
