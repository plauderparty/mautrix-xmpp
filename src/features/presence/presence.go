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

// Forget removes a bare JID and all of its resources entirely, so it becomes
// indistinguishable from a contact whose presence has never been observed.
func (t *Tracker) Forget(bare string) {
	if t == nil || bare == "" {
		return
	}
	bare = strings.ToLower(bare)
	delete(t.known, bare)
	if byResource, ok := t.resources[bare]; ok {
		t.total -= len(byResource)
		delete(t.resources, bare)
	}
}

// NormalizeShow converts an XMPP show value to its bounded canonical form.
// An absent show is the available state and is represented by the empty string.
func NormalizeShow(show string) string {
	show = strings.ToLower(strings.TrimSpace(show))
	switch show {
	case "away", "xa", "dnd", "chat":
		return show
	default:
		return ""
	}
}

// NormalizeStatus bounds a status string to valid UTF-8 and MaxStatusBytes.
func NormalizeStatus(status string) string {
	if len(status) > MaxStatusBytes {
		status = status[:MaxStatusBytes]
		for !utf8.ValidString(status) && len(status) > 0 {
			status = status[:len(status)-1]
		}
	}
	return strings.TrimSpace(strings.ToValidUTF8(status, "\uFFFD"))
}

func (t *Tracker) markKnown(bare string) {
	if _, exists := t.known[bare]; exists || len(t.known) < MaxBareJIDs {
		t.known[bare] = struct{}{}
	}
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
	if !available {
		t.remove(bare, resource)
		t.markKnown(bare)
		return
	}
	if priority < -128 || priority > 127 {
		priority = 0
	}
	t.markKnown(bare)
	byResource, ok := t.resources[bare]
	if !ok {
		if len(t.resources) >= MaxBareJIDs || t.total >= MaxResources {
			return
		}
		byResource = make(map[string]resourceState)
		t.resources[bare] = byResource
	}
	if _, exists := byResource[resource]; !exists {
		if t.total >= MaxResources {
			return
		}
		t.total++
	}
	byResource[resource] = resourceState{
		show:     NormalizeShow(show),
		status:   NormalizeStatus(status),
		priority: priority,
	}
}

func (t *Tracker) remove(bare, resource string) {
	byResource := t.resources[bare]
	if byResource == nil {
		return
	}
	if resource != "" {
		if _, exists := byResource[resource]; exists {
			delete(byResource, resource)
			t.total--
		}
		if len(byResource) == 0 {
			delete(t.resources, bare)
		}
		return
	}
	t.total -= len(byResource)
	delete(t.resources, bare)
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
