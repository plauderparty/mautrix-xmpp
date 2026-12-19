// Package presence tracks XMPP resource availability for roster contacts.
// It is deliberately independent of XML, networking and Matrix types.
package presence

import (
	"strings"
	"unicode/utf8"
)

const (
	MaxBareJIDs    = 2048
	MaxResources   = 4096
	MaxStatusBytes = 512
)

// Summary is the aggregate availability of one bare JID.
type Summary struct {
	Known         bool
	Online        bool
	Show          string
	Status        string
	Priority      int
	ResourceCount int
}

type resourceState struct {
	show     string
	status   string
	priority int
}

// Tracker is a bounded in-memory presence table. It is not safe for concurrent
// use; callers serialize access.
type Tracker struct {
	known     map[string]struct{}
	resources map[string]map[string]resourceState
	total     int
}

// New returns an empty presence tracker.
func New() *Tracker {
	return &Tracker{
		known:     make(map[string]struct{}),
		resources: make(map[string]map[string]resourceState),
	}
}

// Reset drops every observed resource and known-contact marker, for example
// after a fresh XMPP session where presence has not been replayed yet.
func (t *Tracker) Reset() {
	if t == nil {
		return
	}
	clear(t.known)
	clear(t.resources)
	t.total = 0
}

// NormalizeShow converts an XMPP show value to its bounded canonical form.
// An absent show is the available state and is represented by the empty string.
func NormalizeShow(show string) string {
	switch strings.ToLower(strings.TrimSpace(show)) {
	case "away", "xa", "dnd", "chat":
		return strings.ToLower(strings.TrimSpace(show))
	default:
		return ""
	}
}

func normalizeStatus(status string) string {
	if len(status) > MaxStatusBytes {
		status = status[:MaxStatusBytes]
		for !utf8.ValidString(status) && len(status) > 0 {
			status = status[:len(status)-1]
		}
	}
	return strings.TrimSpace(strings.ToValidUTF8(status, "\uFFFD"))
}

// Update applies one presence transition. resource is the resourcepart (empty
// for a bare-JID transition), available is true for available presence and
// false for unavailable/error presence. Unknown show values degrade to the
// default available state and invalid priorities become zero.
func (t *Tracker) Update(bare, resource string, available bool, show, status string, priority int) {
	if t == nil || bare == "" {
		return
	}
	bare = strings.ToLower(bare)
	if priority < -128 || priority > 127 {
		priority = 0
	}
	if !available {
		t.remove(bare, resource)
		if len(t.known) < MaxBareJIDs || t.hasKnown(bare) {
			t.known[bare] = struct{}{}
		}
		return
	}
	if _, ok := t.resources[bare]; !ok {
		if len(t.resources) >= MaxBareJIDs || t.total >= MaxResources {
			// Still record a bare JID as known so a query can distinguish
			// "offline" from "never observed", but do not allocate more state.
			if len(t.known) < MaxBareJIDs {
				t.known[bare] = struct{}{}
			}
			return
		}
		t.resources[bare] = make(map[string]resourceState)
	}
	byResource := t.resources[bare]
	if _, exists := byResource[resource]; !exists && t.total >= MaxResources {
		if len(t.known) < MaxBareJIDs {
			t.known[bare] = struct{}{}
		}
		return
	}
	if _, exists := byResource[resource]; !exists {
		t.total++
	}
	byResource[resource] = resourceState{
		show:     NormalizeShow(show),
		status:   normalizeStatus(status),
		priority: priority,
	}
	if len(t.known) < MaxBareJIDs || t.hasKnown(bare) {
		t.known[bare] = struct{}{}
	}
}

func (t *Tracker) hasKnown(bare string) bool {
	_, ok := t.known[bare]
	return ok
}

func (t *Tracker) remove(bare, resource string) {
	if resource != "" {
		byResource := t.resources[bare]
		if byResource == nil {
			return
		}
		if _, exists := byResource[resource]; exists {
			delete(byResource, resource)
			t.total--
		}
		if len(byResource) == 0 {
			delete(t.resources, bare)
		}
		return
	}
	if byResource, ok := t.resources[bare]; ok {
		t.total -= len(byResource)
		delete(t.resources, bare)
	}
}

// Summary selects the highest-priority available resource for a bare JID.
// Equal priorities prefer the resource with the lexicographically smallest
// resourcepart so the result is deterministic.
func (t *Tracker) Summary(bare string) Summary {
	if t == nil || bare == "" {
		return Summary{}
	}
	bare = strings.ToLower(bare)
	_, known := t.known[bare]
	byResource := t.resources[bare]
	if !known && len(byResource) == 0 {
		return Summary{}
	}
	out := Summary{Known: true, Online: len(byResource) > 0, ResourceCount: len(byResource)}
	if !out.Online {
		return out
	}
	bestName := ""
	first := true
	for name, res := range byResource {
		if first || res.priority > out.Priority ||
			(res.priority == out.Priority && name < bestName) {
			first = false
			bestName = name
			out.Priority = res.priority
			out.Show = res.show
			out.Status = res.status
		}
	}
	return out
}
