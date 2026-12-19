// Package capabilities stores time-bounded evidence about what a remote XMPP
// entity has advertised. An advertisement is evidence for choosing a feature,
// never authority for an access-control or privacy decision.
package capabilities

import (
	"sync"
	"time"
)

type Feature string

const (
	XHTMLIM    Feature = "http://jabber.org/protocol/xhtml-im"
	MAM        Feature = "urn:xmpp:mam:2"
	Blocking   Feature = "urn:xmpp:blocking"
	MUC        Feature = "http://jabber.org/protocol/muc"
	HTTPUpload Feature = "urn:xmpp:http:upload:0"
	// XEP-0486 advertises room-avatar support as vCard-temp support on the
	// room/service, together with a roominfo avatar hash when one is set.
	MUCAvatar Feature = "vcard-temp"
)

type Set struct {
	Entity    string    `json:"entity"`
	Features  []Feature `json:"features"`
	Source    string    `json:"source"`
	Observed  time.Time `json:"observed"`
	ExpiresAt time.Time `json:"expires_at"`
}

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

func NewTable(now func() time.Time) *Table {
	if now == nil {
		now = time.Now
	}
	return &Table{entries: make(map[string]Set), now: now}
}

func (t *Table) Put(set Set) {
	if t == nil || set.Entity == "" {
		return
	}
	if set.Observed.IsZero() {
		set.Observed = t.now()
	}
	t.mu.Lock()
	t.entries[set.Entity] = set
	t.mu.Unlock()
}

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
	return set, true
}

func (t *Table) Has(entity string, feature Feature) (supported, known bool) {
	set, ok := t.Get(entity)
	if !ok {
		return false, false
	}
	return set.Has(feature), true
}

func (t *Table) Invalidate(entity string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.entries, entity)
	t.mu.Unlock()
}

func (t *Table) InvalidateAll() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.entries = make(map[string]Set)
	t.mu.Unlock()
}
