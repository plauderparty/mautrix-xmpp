// Package nick decodes the XEP-0172 user nickname extension and tracks the
// nickname advertised by each available resource of a contact.
package nick

import (
	"sort"
	"strings"

	xmppwire "github.com/mautrix-xmpp/mautrix-xmpp/src/xmpp/wire"
)

// NS is the XEP-0172 user nickname namespace.
const NS = "http://jabber.org/protocol/nick"

// Bounds match the main presence tracker so untrusted presence cannot create
// unbounded per-resource state.
const (
	MaxBareJIDs  = 2048
	MaxResources = 4096
)

// DecodePresence returns the text of the first XEP-0172 nickname child of a
// presence stanza. An element with child elements is ignored because the
// nickname extension is text-only.
func DecodePresence(stanza *xmppwire.Element) string {
	if stanza == nil || stanza.Name.Local != "presence" {
		return ""
	}
	child := stanza.Child(NS, "nick")
	if child == nil || len(child.Children) != 0 {
		return ""
	}
	return child.Text
}

type resourceState struct {
	nickname string
	priority int
}

// Tracker remembers nicknames advertised by currently available resources.
type Tracker struct {
	resources map[string]map[string]resourceState
	total     int
}

// NewTracker returns an empty nickname tracker.
func NewTracker() *Tracker {
	return &Tracker{resources: make(map[string]map[string]resourceState)}
}

// Reset drops every tracked resource, for example when a fresh session starts.
func (t *Tracker) Reset() {
	if t == nil {
		return
	}
	clear(t.resources)
	t.total = 0
}

// Forget removes all tracked resources for a bare JID.
func (t *Tracker) Forget(bare string) {
	if t == nil || bare == "" {
		return
	}
	bare = strings.ToLower(bare)
	if byResource, ok := t.resources[bare]; ok {
		t.total -= len(byResource)
		delete(t.resources, bare)
	}
}

// Update records available presence for one resource. An unavailable resource
// removes only that resource; an unavailable bare JID removes every resource.
func (t *Tracker) Update(bare, resource, nickname string, priority int, available bool) {
	if t == nil || bare == "" {
		return
	}
	bare = strings.ToLower(bare)
	if !available {
		byResource := t.resources[bare]
		if byResource == nil {
			return
		}
		if resource != "" {
			if _, ok := byResource[resource]; ok {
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
		return
	}
	if priority < -128 || priority > 127 {
		priority = 0
	}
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
	byResource[resource] = resourceState{nickname: nickname, priority: priority}
}

// Nickname returns the advertised nickname from the highest-priority available
// resource that has one. Equal priorities prefer the lexicographically smallest
// resourcepart. It returns an empty string when no available resource advertises
// a nickname.
func (t *Tracker) Nickname(bare string) string {
	if t == nil || bare == "" {
		return ""
	}
	byResource := t.resources[strings.ToLower(bare)]
	if len(byResource) == 0 {
		return ""
	}
	names := make([]string, 0, len(byResource))
	for name, state := range byResource {
		if state.nickname != "" {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return ""
	}
	sort.Strings(names)
	bestName := names[0]
	best := byResource[bestName]
	for _, name := range names[1:] {
		state := byResource[name]
		if state.priority > best.priority {
			bestName, best = name, state
		}
	}
	return best.nickname
}
